package workflowsstepfunctions

import (
	"context"
	"encoding/base64"
	"errors"
	"strings"
	"testing"

	"github.com/mdhedley/gcp-migration-bridges/sdks/go/core"
)

type customWorkflowsTransport struct {
	state  string
	result string
}

func (c *customWorkflowsTransport) CreateExecution(_ context.Context, parent, argument, callLogLevel string, _ map[string]string) (WorkflowExecutionRecord, error) {
	return WorkflowExecutionRecord{
		Name:         parent + "/executions/custom-go-66",
		State:        c.state,
		Argument:     argument,
		StartTime:    "2026-11-29T10:00:00Z",
		CallLogLevel: callLogLevel,
		CallbackID:   "cb-go-66",
		CallbackURL:  "https://example.invalid/cb/cb-go-66",
	}, nil
}

func (c *customWorkflowsTransport) GetExecution(_ context.Context, name string, _ map[string]string) (WorkflowExecutionRecord, error) {
	end := ""
	if c.state != "ACTIVE" {
		end = "2026-11-29T10:01:00Z"
	}
	return WorkflowExecutionRecord{
		Name:        name,
		State:       c.state,
		Argument:    `{"orderId":"go-66"}`,
		Result:      c.result,
		StartTime:   "2026-11-29T10:00:00Z",
		EndTime:     end,
		CallbackID:  "cb-go-66",
		CallbackURL: "https://example.invalid/cb/cb-go-66",
	}, nil
}

func (c *customWorkflowsTransport) ListExecutions(_ context.Context, _ string, _ map[string]string) ([]WorkflowExecutionRecord, error) {
	return nil, nil
}

func (c *customWorkflowsTransport) CancelExecution(_ context.Context, name string, _ map[string]string) (WorkflowExecutionRecord, error) {
	c.state = "CANCELLED"
	return WorkflowExecutionRecord{Name: name, State: "CANCELLED", EndTime: "2026-11-29T10:01:00Z"}, nil
}

func (c *customWorkflowsTransport) ListStepEntries(_ context.Context, _ string, _ map[string]string) ([]StepEntryRecord, error) {
	return nil, nil
}

func (c *customWorkflowsTransport) SendCallback(_ context.Context, _ string, payload map[string]any, _ map[string]string) (WorkflowExecutionRecord, error) {
	okVal, hasOk := payload["ok"].(bool)
	if hasOk && !okVal {
		c.state = "FAILED"
		c.result = ""
	} else {
		c.state = "SUCCEEDED"
		c.result, _ = payload["output"].(string)
	}
	return WorkflowExecutionRecord{State: c.state}, nil
}

func (c *customWorkflowsTransport) SendHeartbeat(_ context.Context, _ string, _ map[string]string) (map[string]any, error) {
	return map[string]any{"ok": true}, nil
}

func (c *customWorkflowsTransport) GetWorkflow(_ context.Context, _ string, _ map[string]string) (WorkflowDefinitionRecord, error) {
	return WorkflowDefinitionRecord{}, &BridgeError{Code: "StateMachineDoesNotExist", Message: "missing", StatusCode: 400, Sentinel: ErrStateMachineDoesNotExist}
}

func (c *customWorkflowsTransport) CreateWorkflow(_ context.Context, parent, workflowID, sourceContents, description string, _ map[string]string) (WorkflowDefinitionRecord, error) {
	return WorkflowDefinitionRecord{
		Name:           parent + "/workflows/" + workflowID,
		State:          "ACTIVE",
		CreateTime:     "2026-11-29T10:00:00Z",
		Description:    description,
		SourceContents: sourceContents,
	}, nil
}

func TestNativeEscapeHatchSchemaModeAuditAndOperations(t *testing.T) {
	ctx := context.Background()
	tr := NewInMemoryWorkflowsTransport()
	tr.RegisterWorkflow("acme-prod", "us-central1", "orders", "main:\n  steps:\n    - ok:\n        return: done\n", "Order saga")

	if _, err := NewClient(ctx, ClientOptions{SchemaMode: core.SchemaMode("BOGUS"), Transport: tr}); err == nil {
		t.Fatalf("expected error on invalid SchemaMode")
	}

	client, err := NewClient(ctx, ClientOptions{
		ProjectID:  "acme-prod",
		Region:     "us-central1",
		SchemaMode: core.StrictEnvelope,
		Transport:  tr,
	})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer func() { _ = client.Close() }()

	if client.Native() == nil {
		t.Fatalf("expected non-nil *executions.Client from Native()")
	}
	if client.SchemaMode() != core.StrictEnvelope {
		t.Fatalf("expected STRICT_ENVELOPE, got %s", client.SchemaMode())
	}

	actor := core.AuditActor{
		Actor:     "alice@corp.com",
		OIDCToken: "eyJ.go-sfn-secret-jwt",
		Reason:    "order-saga",
	}
	if strings.Contains(actor.String(), "go-sfn-secret-jwt") {
		t.Fatalf("expected OIDC token redaction in AuditActor.String()")
	}
	scoped := client.WithAuditActor(actor)

	smArn := "arn:aws:states:us-east-1:123456789012:stateMachine:orders"
	if _, err := scoped.StartExecution(ctx, StartExecutionInput{StateMachineArn: smArn, Name: "bad", Input: "{bad"}); !errors.Is(err, ErrInvalidExecutionInput) {
		t.Fatalf("expected ErrInvalidExecutionInput, got %v", err)
	}
	if _, err := scoped.StartExecution(ctx, StartExecutionInput{StateMachineArn: smArn, Name: "ws", Input: "   "}); !errors.Is(err, ErrInvalidExecutionInput) {
		t.Fatalf("expected ErrInvalidExecutionInput for whitespace input, got %v", err)
	}
	if _, err := scoped.StartExecution(ctx, StartExecutionInput{StateMachineArn: smArn, Name: "garbage", Input: `{"a":1} garbage`}); !errors.Is(err, ErrInvalidExecutionInput) {
		t.Fatalf("expected ErrInvalidExecutionInput for trailing garbage, got %v", err)
	}
	if _, err := scoped.StartSyncExecution(ctx, StartExecutionInput{StateMachineArn: smArn, Name: "garbage-sync", Input: `{"a":1} garbage`}); !errors.Is(err, ErrInvalidExecutionInput) {
		t.Fatalf("expected ErrInvalidExecutionInput for sync trailing garbage, got %v", err)
	}

	st1, err := scoped.StartExecution(ctx, StartExecutionInput{StateMachineArn: smArn, Name: "dup-go", Input: `{"b":2,"a":1}`})
	if err != nil {
		t.Fatalf("StartExecution failed: %v", err)
	}
	meta, ok := st1["_bridgeMeta"].(map[string]any)
	if !ok || meta["schemaMode"] != "STRICT_ENVELOPE" {
		t.Fatalf("expected STRICT_ENVELOPE _bridgeMeta, got %+v", st1)
	}

	st2, err := scoped.StartExecution(ctx, StartExecutionInput{StateMachineArn: smArn, Name: "dup-go", Input: `{ "a": 1, "b": 2 }`})
	if err != nil {
		t.Fatalf("idempotent StartExecution failed: %v", err)
	}
	if st2["executionArn"] != st1["executionArn"] {
		t.Fatalf("expected idempotent executionArn %v, got %v", st1["executionArn"], st2["executionArn"])
	}
	createCalls := 0
	for _, c := range tr.Calls {
		if c.Op == "createExecution" {
			createCalls++
			if !strings.Contains(c.Headers["X-Goog-Request-Reason"], "alice@corp.com") ||
				!strings.Contains(c.Headers["X-Goog-Request-Reason"], "src=sfn.StartExecution") {
				t.Fatalf("unexpected X-Goog-Request-Reason: %q", c.Headers["X-Goog-Request-Reason"])
			}
			if c.Headers["Authorization"] != "Bearer eyJ.go-sfn-secret-jwt" {
				t.Fatalf("unexpected Authorization header: %q", c.Headers["Authorization"])
			}
		}
	}
	if createCalls != 1 {
		t.Fatalf("expected 1 createExecution call after idempotent retry, got %d", createCalls)
	}

	if _, err := scoped.StartExecution(ctx, StartExecutionInput{StateMachineArn: smArn, Name: "dup-go", Input: `{"a":99}`}); !errors.Is(err, ErrExecutionAlreadyExists) {
		t.Fatalf("expected ErrExecutionAlreadyExists, got %v", err)
	}

	syncOut, err := scoped.StartSyncExecution(ctx, StartExecutionInput{StateMachineArn: smArn, Name: "sync-go", Input: `{"fast":true}`})
	if err != nil || syncOut["status"] != "SUCCEEDED" {
		t.Fatalf("StartSyncExecution failed: out=%+v err=%v", syncOut, err)
	}

	execArn := st1["executionArn"].(string)
	desc, err := scoped.DescribeExecution(ctx, execArn)
	if err != nil || desc["status"] != "SUCCEEDED" {
		t.Fatalf("DescribeExecution failed: desc=%+v err=%v", desc, err)
	}

	hist, err := scoped.GetExecutionHistory(ctx, execArn, 100, false, true)
	if err != nil {
		t.Fatalf("GetExecutionHistory failed: %v", err)
	}
	events := hist["events"].([]map[string]any)
	if events[0]["type"] != "ExecutionStarted" || events[len(events)-1]["type"] != "ExecutionSucceeded" {
		t.Fatalf("unexpected history events: %+v", events)
	}

	listed, err := scoped.ListExecutions(ctx, smArn, "SUCCEEDED", 100)
	if err != nil || len(listed["executions"].([]map[string]any)) != 2 {
		t.Fatalf("ListExecutions SUCCEEDED failed: %+v err=%v", listed, err)
	}
	running, err := scoped.ListExecutions(ctx, smArn, "RUNNING", 100)
	if err != nil || len(running["executions"].([]map[string]any)) != 0 {
		t.Fatalf("ListExecutions RUNNING failed: %+v err=%v", running, err)
	}

	cbExec, err := scoped.StartExecution(ctx, StartExecutionInput{StateMachineArn: smArn, Name: "cancel-go", Input: `{"waitForCallback":true}`})
	if err != nil {
		t.Fatalf("callback StartExecution failed: %v", err)
	}
	if _, err := scoped.StopExecution(ctx, cbExec["executionArn"].(string), "", ""); err != nil {
		t.Fatalf("StopExecution failed: %v", err)
	}
	aborted, err := scoped.DescribeExecution(ctx, cbExec["executionArn"].(string))
	if err != nil || aborted["status"] != "ABORTED" {
		t.Fatalf("expected ABORTED after StopExecution, got %+v err=%v", aborted, err)
	}

	if _, err := scoped.DescribeExecution(ctx, "arn:aws:states:us-east-1:000000000000:execution:orders:missing"); !errors.Is(err, ErrExecutionDoesNotExist) {
		t.Fatalf("expected ErrExecutionDoesNotExist, got %v", err)
	}

	sm, err := scoped.DescribeStateMachine(ctx, smArn)
	if err != nil || sm["name"] != "orders" {
		t.Fatalf("DescribeStateMachine failed: %+v err=%v", sm, err)
	}
	_, cerr := scoped.CreateStateMachine(ctx, "blocked", "{}", "arn:aws:iam::0:role/r")
	var berr *BridgeError
	if !errors.As(cerr, &berr) || !errors.Is(cerr, ErrAccessDenied) || berr.ErrorOrigin != "bridge-cpguard" {
		t.Fatalf("expected bridge-cpguard AccessDeniedException, got %v", cerr)
	}
}

func TestCustomTransportCallbacksHeartbeatAndDevProvisioning(t *testing.T) {
	ctx := context.Background()
	customTr := &customWorkflowsTransport{state: "ACTIVE"}
	client, err := NewClient(ctx, ClientOptions{
		AutoProvisionDev: true,
		Transport:        customTr,
	})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer func() { _ = client.Close() }()

	started, err := client.StartExecution(ctx, StartExecutionInput{
		StateMachineArn: "arn:aws:states:us-east-1:123456789012:stateMachine:saga",
		Input:           `{"orderId":"go-66"}`,
	})
	if err != nil {
		t.Fatalf("StartExecution failed: %v", err)
	}
	execArn := started["executionArn"].(string)
	if execArn != "arn:aws:states:us-east-1:000000000000:execution:saga:custom-go-66" {
		t.Fatalf("expected custom-go-66 executionArn, got %q", execArn)
	}

	if _, err := client.SendTaskHeartbeat(ctx, started["taskToken"].(string)); err != nil {
		t.Fatalf("SendTaskHeartbeat failed: %v", err)
	}

	unpadded := base64.RawURLEncoding.EncodeToString([]byte(execArn))
	if _, err := client.SendTaskSuccess(ctx, unpadded, "{bad"); !errors.Is(err, ErrInvalidOutput) {
		t.Fatalf("expected ErrInvalidOutput, got %v", err)
	}
	if _, err := client.SendTaskSuccess(ctx, unpadded, ""); !errors.Is(err, ErrInvalidOutput) {
		t.Fatalf("expected ErrInvalidOutput for empty output, got %v", err)
	}
	if _, err := client.SendTaskSuccess(ctx, unpadded, "   "); !errors.Is(err, ErrInvalidOutput) {
		t.Fatalf("expected ErrInvalidOutput for whitespace output, got %v", err)
	}
	if _, err := client.SendTaskSuccess(ctx, unpadded, `{"approved":true} garbage`); !errors.Is(err, ErrInvalidOutput) {
		t.Fatalf("expected ErrInvalidOutput for trailing garbage output, got %v", err)
	}
	if _, err := client.SendTaskSuccess(ctx, unpadded, `{"approved":true}`); err != nil {
		t.Fatalf("SendTaskSuccess failed: %v", err)
	}

	desc, err := client.DescribeExecution(ctx, execArn)
	if err != nil || desc["status"] != "SUCCEEDED" || desc["output"] != `{"approved":true}` {
		t.Fatalf("unexpected DescribeExecution after SendTaskSuccess: %+v err=%v", desc, err)
	}
	if _, err := client.SendTaskSuccess(ctx, unpadded, "{}"); !errors.Is(err, ErrTaskTimedOut) {
		t.Fatalf("expected ErrTaskTimedOut after completion, got %v", err)
	}
	if _, err := client.DescribeStateMachine(ctx, "missing"); !errors.Is(err, ErrStateMachineDoesNotExist) {
		t.Fatalf("expected ErrStateMachineDoesNotExist, got %v", err)
	}
	created, err := client.CreateStateMachine(ctx, "dev-wf", `{"StartAt":"Ok","States":{"Ok":{"Type":"Pass","End":true}}}`, "arn:aws:iam::0:role/r")
	if err != nil || !strings.HasSuffix(created["stateMachineArn"].(string), ":stateMachine:dev-wf") {
		t.Fatalf("CreateStateMachine failed: %+v err=%v", created, err)
	}

	mem := NewInMemoryWorkflowsTransport()
	c2, err := NewClient(ctx, ClientOptions{Transport: mem})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	defer func() { _ = c2.Close() }()

	fExec, err := c2.StartExecution(ctx, StartExecutionInput{
		StateMachineArn: "arn:aws:states:us-east-1:123456789012:stateMachine:saga",
		Name:            "fail-go",
		Input:           `{"waitForCallback":true}`,
	})
	if err != nil {
		t.Fatalf("StartExecution failed: %v", err)
	}
	padded := base64.URLEncoding.EncodeToString([]byte(fExec["executionArn"].(string)))
	if _, err := c2.SendTaskFailure(ctx, padded, "PaymentDeclined", "insufficient funds"); err != nil {
		t.Fatalf("SendTaskFailure failed: %v", err)
	}
	fDesc, err := c2.DescribeExecution(ctx, fExec["executionArn"].(string))
	if err != nil || fDesc["status"] != "FAILED" || fDesc["error"] != "PaymentDeclined" {
		t.Fatalf("expected FAILED PaymentDeclined, got %+v err=%v", fDesc, err)
	}
	if _, err := c2.SendTaskHeartbeat(ctx, padded); !errors.Is(err, ErrTaskTimedOut) {
		t.Fatalf("expected ErrTaskTimedOut on heartbeat, got %v", err)
	}
	if _, err := c2.SendTaskSuccess(ctx, "bad!token!", "{}"); !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("expected ErrInvalidToken, got %v", err)
	}
	anonSync, err := c2.StartSyncExecution(ctx, StartExecutionInput{
		StateMachineArn: "arn:aws:states:us-east-1:123456789012:stateMachine:saga",
		Input:           `{"anon":true}`,
	})
	if err != nil {
		t.Fatalf("StartSyncExecution omitted name failed: %v", err)
	}
	if !strings.HasSuffix(anonSync["executionArn"].(string), ":"+anonSync["name"].(string)) {
		t.Fatalf("expected executionArn %q to end with :%s", anonSync["executionArn"], anonSync["name"])
	}
}

package workflows

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func newTestPipelineHandler(t *testing.T, autoProvisionDev bool, backend Backend) (*bridgecore.Pipeline, *Handler) {
	t.Helper()
	cfg, err := LoadConfigFromLookup(bridgecore.Config{
		BridgeName:   "workflows-stepfunctions",
		AuthMode:     auth.AuthModeWorkloadPassthrough,
		ListenAddr:   "127.0.0.1:8093",
		GCPProjectID: "demo-project",
		GCPRegion:    "us-central1",
		CPGuard: cpguard.Config{
			AutoProvisionDev: autoProvisionDev,
			TerraformModule:  "//terraform/modules/workflows-stepfunctions",
		},
	}, nil)
	if err != nil {
		t.Fatalf("LoadConfigFromLookup: %v", err)
	}
	if backend == nil {
		backend = NewMemoryBackend(cfg)
	}
	h := NewHandler(cfg, backend)
	p, err := bridgecore.NewPipeline(t.Context(), bridgecore.PipelineOptions{
		Config: bridgecore.Config{
			BridgeName:   "workflows-stepfunctions",
			AuthMode:     auth.AuthModeWorkloadPassthrough,
			ListenAddr:   "127.0.0.1:8093",
			GCPProjectID: "demo-project",
			GCPRegion:    "us-central1",
			CPGuard: cpguard.Config{
				AutoProvisionDev: autoProvisionDev,
				TerraformModule:  "//terraform/modules/workflows-stepfunctions",
			},
		},
		GCPBackendName:  "workflowexecutions",
		DefaultProtocol: protocol.ProtocolAWSJSON10,
		DefaultService:  "states",
		OperationClassifier: func(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
			return h.OperationClassifier(r, cls)
		},
		AuditTargetExtractor: ExtractAuditTarget,
		ErrorHandler:         h.HandleError,
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	t.Cleanup(func() { _ = p.Telemetry.Shutdown(t.Context()) })
	return p, h
}

func doSFNRPC(t *testing.T, h http.Handler, target string, body map[string]any) *httptest.ResponseRecorder {
	t.Helper()
	raw, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8093/", bytes.NewReader(raw))
	req.Header.Set("Content-Type", protocol.ContentTypeAWSJSON10)
	req.Header.Set("X-Amz-Target", target)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func TestDualTargetsIdempotencyAndValidation(t *testing.T) {
	p, _ := newTestPipelineHandler(t, false, nil)
	smARN := "arn:aws:states:us-east-1:000000000000:stateMachine:order-saga"

	// 1. Invalid JSON input -> 400 InvalidExecutionInput
	rBad := doSFNRPC(t, p, "AWSStepFunctions.StartExecution", map[string]any{
		"stateMachineArn": smARN,
		"name":            "bad-in",
		"input":           "{not-json",
	})
	if rBad.Code != http.StatusBadRequest || !strings.Contains(rBad.Body.String(), "InvalidExecutionInput") {
		t.Fatalf("bad input = %d %s", rBad.Code, rBad.Body.String())
	}
	if ct := rBad.Header().Get("Content-Type"); ct != protocol.ContentTypeAWSJSON10 {
		t.Fatalf("error Content-Type = %q, want %q", ct, protocol.ContentTypeAWSJSON10)
	}

	// 2. StartExecution with canonical JSON & idempotency
	r1 := doSFNRPC(t, p, "AWSStepFunctions.StartExecution", map[string]any{
		"stateMachineArn": smARN,
		"name":            "exec-1",
		"input":           `{"b":2,"a":1}`,
	})
	if r1.Code != http.StatusOK {
		t.Fatalf("StartExecution = %d %s", r1.Code, r1.Body.String())
	}
	var d1 map[string]any
	_ = json.Unmarshal(r1.Body.Bytes(), &d1)
	execARN := d1["executionArn"].(string)

	// Identical canonical JSON (different whitespace/key order) -> idempotent 200
	rIdem := doSFNRPC(t, p, "AWSStepFunctions.StartExecution", map[string]any{
		"stateMachineArn": smARN,
		"name":            "exec-1",
		"input":           `{ "a": 1, "b": 2 }`,
	})
	if rIdem.Code != http.StatusOK {
		t.Fatalf("idempotent StartExecution = %d %s", rIdem.Code, rIdem.Body.String())
	}

	// Differing input with same name -> 400 ExecutionAlreadyExists
	rDup := doSFNRPC(t, p, "AWSStepFunctions.StartExecution", map[string]any{
		"stateMachineArn": smARN,
		"name":            "exec-1",
		"input":           `{"a":99}`,
	})
	if rDup.Code != http.StatusBadRequest || !strings.Contains(rDup.Body.String(), "ExecutionAlreadyExists") {
		t.Fatalf("duplicate input mismatch = %d %s", rDup.Code, rDup.Body.String())
	}

	// 3. Dual X-Amz-Target prefix: AmazonStatesService.DescribeExecution + GetExecutionHistory
	rDesc := doSFNRPC(t, p, "AmazonStatesService.DescribeExecution", map[string]any{
		"executionArn": execARN,
	})
	if rDesc.Code != http.StatusOK || !strings.Contains(rDesc.Body.String(), `"SUCCEEDED"`) {
		t.Fatalf("DescribeExecution = %d %s", rDesc.Code, rDesc.Body.String())
	}

	rHist := doSFNRPC(t, p, "AmazonStatesService.GetExecutionHistory", map[string]any{
		"executionArn": execARN,
	})
	if rHist.Code != http.StatusOK || !strings.Contains(rHist.Body.String(), `"ExecutionStarted"`) {
		t.Fatalf("GetExecutionHistory = %d %s", rHist.Code, rHist.Body.String())
	}

	// 4. ListExecutions & DescribeStateMachine
	rList := doSFNRPC(t, p, "AWSStepFunctions.ListExecutions", map[string]any{
		"stateMachineArn": smARN,
		"statusFilter":    "SUCCEEDED",
	})
	if rList.Code != http.StatusOK || !strings.Contains(rList.Body.String(), execARN) {
		t.Fatalf("ListExecutions = %d %s", rList.Code, rList.Body.String())
	}
	rDSM := doSFNRPC(t, p, "AWSStepFunctions.DescribeStateMachine", map[string]any{
		"stateMachineArn": smARN,
	})
	if rDSM.Code != http.StatusOK || !strings.Contains(rDSM.Body.String(), "order-saga") {
		t.Fatalf("DescribeStateMachine = %d %s", rDSM.Code, rDSM.Body.String())
	}

	// 5. CreateStateMachine blocked by cpguard when AUTO_PROVISION_DEV=false
	rCreate := doSFNRPC(t, p, "AWSStepFunctions.CreateStateMachine", map[string]any{
		"name":       "new-sm",
		"definition": `{"StartAt":"A","States":{"A":{"Type":"Pass","End":true}}}`,
		"roleArn":    "arn:aws:iam::000000000000:role/r",
	})
	if rCreate.Code != http.StatusBadRequest || !strings.Contains(rCreate.Body.String(), "AccessDeniedException") || rCreate.Header().Get("X-Bridge-Error-Origin") != "bridge-cpguard" {
		t.Fatalf("CreateStateMachine under cpguard = %d headers=%v body=%s", rCreate.Code, rCreate.Header(), rCreate.Body.String())
	}
}

func TestTaskTokenStrictVerificationAndFraming(t *testing.T) {
	now := int64(1797000000)
	clock := func() time.Time { return time.Unix(now, 0).UTC() }
	codec := NewTaskTokenCodecWithOptions([]byte("0123456789abcdef0123456789abcdef"), time.Hour, clock)

	tok, err := codec.Seal(TokenPayload{
		ExecARN:     "arn:aws:states:us-east-1:000000000000:execution:wf:e1",
		CallbackURL: "https://workflowexecutions.googleapis.com/v1/cb-1",
		CallbackID:  "cb-secret-999",
	})
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	decoded, err := codec.Decode(tok)
	if err != nil || !decoded.Sealed {
		t.Fatalf("Decode valid sealed token = (%+v, %v), want Sealed=true", decoded, err)
	}

	// Unsigned bare-ARN token rejected.
	if _, err := codec.Decode(base64.StdEncoding.EncodeToString([]byte(decoded.ExecARN))); err == nil {
		t.Fatal("expected bare-ARN token to be rejected")
	}

	// ClaimCallback rejects unsealed payload and mismatched CallbackID/CallbackURL.
	store := NewExecutionStore(time.Hour)
	store.Put(&ExecutionRecord{
		ExecutionARN: decoded.ExecARN,
		CallbackURL:  decoded.CallbackURL,
		CallbackID:   decoded.CallbackID,
		Status:       "RUNNING",
	})
	unsealed := decoded
	unsealed.Sealed = false
	if _, err := store.ClaimCallback(unsealed); err == nil {
		t.Fatal("expected ClaimCallback to reject Sealed=false")
	}
	mismatchID := decoded
	mismatchID.CallbackID = ""
	if _, err := store.ClaimCallback(mismatchID); err == nil {
		t.Fatal("expected ClaimCallback to reject empty CallbackID when execution has one")
	}
	mismatchURL := decoded
	mismatchURL.CallbackURL = ""
	if _, err := store.ClaimCallback(mismatchURL); err == nil {
		t.Fatal("expected ClaimCallback to reject empty CallbackURL when execution has one")
	}

	// Length-prefixed MAC prevents NUL-delimiter collisions.
	s1 := codec.signBytes(1, "a\x00b", "c", "d", now)
	s2 := codec.signBytes(1, "a", "b\x00c", "d", now)
	if bytes.Equal(s1, s2) {
		t.Fatal("expected length-prefixed MACs to differ on NUL-shifted boundaries")
	}

	// Non-canonical uppercase/whitespace signature rejected.
	raw, _ := decodeBase64Flexible(tok)
	var st sealedToken
	_ = json.Unmarshal(raw, &st)
	st.Signature = strings.ToUpper(st.Signature)
	upperRaw, _ := json.Marshal(st)
	if _, err := codec.Decode(base64.URLEncoding.EncodeToString(upperRaw)); err == nil {
		t.Fatal("expected uppercase signature to be rejected")
	}

	// Expired and future-dated tokens rejected.
	expCodec := NewTaskTokenCodecWithOptions([]byte("0123456789abcdef0123456789abcdef"), time.Hour, func() time.Time {
		return time.Unix(now+3601, 0).UTC()
	})
	if _, err := expCodec.Decode(tok); err == nil {
		t.Fatal("expected expired token to be rejected")
	}
	futureTok, _ := codec.Seal(TokenPayload{ExecARN: decoded.ExecARN, IssuedAt: now + 600})
	if _, err := codec.Decode(futureTok); err == nil {
		t.Fatal("expected future-dated token to be rejected")
	}

	// Non-loopback bind without SFN_TASK_TOKEN_SECRET fails closed.
	if _, err := LoadConfigFromLookup(bridgecore.Config{
		BridgeName: "workflows-stepfunctions",
		ListenAddr: "0.0.0.0:8093",
	}, nil); err == nil {
		t.Fatal("expected non-loopback LoadConfigFromLookup without SFN_TASK_TOKEN_SECRET to fail")
	}
}

func TestTaskTokensHeartbeatAndFallbackBase64URL(t *testing.T) {
	p, _ := newTestPipelineHandler(t, true, nil)
	smARN := "arn:aws:states:us-east-1:000000000000:stateMachine:cb-wf"

	// 1. Sealed token + Heartbeat + SendTaskSuccess
	rStart := doSFNRPC(t, p, "AWSStepFunctions.StartExecution", map[string]any{
		"stateMachineArn": smARN,
		"name":            "cb-1",
		"input":           `{"waitForCallback":true}`,
	})
	if rStart.Code != http.StatusOK {
		t.Fatalf("StartExecution = %d %s", rStart.Code, rStart.Body.String())
	}
	var startDoc map[string]any
	_ = json.Unmarshal(rStart.Body.Bytes(), &startDoc)
	execARN := startDoc["executionArn"].(string)
	tok := startDoc["taskToken"].(string)

	rHB := doSFNRPC(t, p, "AWSStepFunctions.SendTaskHeartbeat", map[string]any{"taskToken": tok})
	if rHB.Code != http.StatusOK {
		t.Fatalf("SendTaskHeartbeat = %d %s", rHB.Code, rHB.Body.String())
	}

	// Bad output JSON -> 400 InvalidOutput
	rBadOut := doSFNRPC(t, p, "AWSStepFunctions.SendTaskSuccess", map[string]any{
		"taskToken": tok,
		"output":    "{bad",
	})
	if rBadOut.Code != http.StatusBadRequest || !strings.Contains(rBadOut.Body.String(), "InvalidOutput") {
		t.Fatalf("SendTaskSuccess bad output = %d %s", rBadOut.Code, rBadOut.Body.String())
	}

	// Unsigned base64url(execARN) fallback token MUST be rejected.
	rNoCB := doSFNRPC(t, p, "AWSStepFunctions.StartExecution", map[string]any{
		"stateMachineArn": smARN,
		"name":            "no-cb-1",
		"input":           `{"orderId":"123"}`,
	})
	var noCBDoc map[string]any
	_ = json.Unmarshal(rNoCB.Body.Bytes(), &noCBDoc)
	noCBArn := noCBDoc["executionArn"].(string)
	fallbackTok := base64.URLEncoding.EncodeToString([]byte(noCBArn))

	rSucc := doSFNRPC(t, p, "AWSStepFunctions.SendTaskSuccess", map[string]any{
		"taskToken": fallbackTok,
		"output":    `{"approved":true}`,
	})
	if rSucc.Code != http.StatusBadRequest || !strings.Contains(rSucc.Body.String(), "InvalidToken") {
		t.Fatalf("unsigned fallback SendTaskSuccess = %d %s, want 400 InvalidToken", rSucc.Code, rSucc.Body.String())
	}

	// SendTaskFailure + Heartbeat after termination -> TaskTimedOut
	rFail := doSFNRPC(t, p, "AWSStepFunctions.SendTaskFailure", map[string]any{
		"taskToken": tok,
		"error":     "PaymentDeclined",
		"cause":     "card expired",
	})
	if rFail.Code != http.StatusOK {
		t.Fatalf("SendTaskFailure = %d %s", rFail.Code, rFail.Body.String())
	}
	rHB2 := doSFNRPC(t, p, "AWSStepFunctions.SendTaskHeartbeat", map[string]any{"taskToken": tok})
	if rHB2.Code != http.StatusBadRequest || !strings.Contains(rHB2.Body.String(), "TaskTimedOut") {
		t.Fatalf("Heartbeat on failed exec = %d %s", rHB2.Code, rHB2.Body.String())
	}

	// Tampered signed token -> InvalidToken
	tampered := tok[:len(tok)-4] + "AAAA"
	rTamper := doSFNRPC(t, p, "AWSStepFunctions.SendTaskHeartbeat", map[string]any{"taskToken": tampered})
	if rTamper.Code != http.StatusBadRequest || !strings.Contains(rTamper.Body.String(), "InvalidToken") {
		t.Fatalf("tampered token = %d %s", rTamper.Code, rTamper.Body.String())
	}
	_ = execARN
}

func TestAzureLogicAppsAndDurableFunctionsRoutes(t *testing.T) {
	p, _ := newTestPipelineHandler(t, false, nil)

	// 1. Logic Apps HTTP trigger
	reqLA := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8093/workflows/invoice-wf/triggers/manual/paths/invoke?api-version=2016-06-01", strings.NewReader(`{"invoiceId":"inv-1"}`))
	reqLA.Header.Set("Content-Type", "application/json")
	rrLA := httptest.NewRecorder()
	p.ServeHTTP(rrLA, reqLA)
	if rrLA.Code != http.StatusAccepted || rrLA.Header().Get("X-Ms-Workflow-Run-Id") == "" {
		t.Fatalf("Logic Apps trigger = %d headers=%v body=%s", rrLA.Code, rrLA.Header(), rrLA.Body.String())
	}

	// 2. Durable Functions start + status + raiseEvent
	reqDF := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8093/runtime/webhooks/durabletask/orchestrators/OrderSaga", strings.NewReader(`{"waitForCallback":true}`))
	reqDF.Header.Set("Content-Type", "application/json")
	rrDF := httptest.NewRecorder()
	p.ServeHTTP(rrDF, reqDF)
	if rrDF.Code != http.StatusAccepted {
		t.Fatalf("Durable Functions start = %d %s", rrDF.Code, rrDF.Body.String())
	}
	var dfDoc map[string]any
	_ = json.Unmarshal(rrDF.Body.Bytes(), &dfDoc)
	statusURI := dfDoc["statusQueryGetUri"].(string)

	reqStat := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8093"+statusURI, nil)
	rrStat := httptest.NewRecorder()
	p.ServeHTTP(rrStat, reqStat)
	if rrStat.Code != http.StatusOK || !strings.Contains(rrStat.Body.String(), `"Running"`) {
		t.Fatalf("Durable status = %d %s", rrStat.Code, rrStat.Body.String())
	}
}

func TestGCPBackendAgainstMockWorkflowsServerAndFaultInjection(t *testing.T) {
	// Mock Cloud Workflows + Faults server
	faultActive := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz/ready" {
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.URL.Path == "/_debug/faults" {
			if faultActive {
				_ = json.NewEncoder(w).Encode([]map[string]any{
					{"service": "workflowexecutions", "code": "RESOURCE_EXHAUSTED", "message": "quota exceeded"},
				})
				return
			}
			_, _ = w.Write([]byte("[]"))
			return
		}
		if strings.HasSuffix(r.URL.Path, "/executions") && r.Method == http.MethodPost {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name":       "projects/demo-project/locations/us-central1/workflows/wf1/executions/exec-1",
				"state":      "ACTIVE",
				"callbackId": "cb-1",
				"startTime":  "2026-11-29T10:00:00Z",
			})
			return
		}
		if strings.HasPrefix(r.URL.Path, "/_mockgcp/workflows/callbacks/") && r.Method == http.MethodPost {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name":  "projects/demo-project/locations/us-central1/workflows/wf1/executions/exec-1",
				"state": "SUCCEEDED",
			})
			return
		}
		if strings.HasSuffix(r.URL.Path, "/stepEntries") {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"stepEntries":[{"name":"s1","step":"init","state":"STATE_SUCCEEDED","createTime":"2026-11-29T10:00:00Z"}]}`))
			return
		}
		if strings.Contains(r.URL.Path, "/executions/exec-1") && r.Method == http.MethodGet {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name":      "projects/demo-project/locations/us-central1/workflows/wf1/executions/exec-1",
				"state":     "SUCCEEDED",
				"result":    `{"ok":true}`,
				"startTime": "2026-11-29T10:00:00Z",
				"endTime":   "2026-11-29T10:00:01Z",
			})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	cfg, err := LoadConfigFromLookup(bridgecore.Config{
		BridgeName:   "workflows-stepfunctions",
		AuthMode:     auth.AuthModeWorkloadPassthrough,
		GCPProjectID: "demo-project",
		GCPRegion:    "us-central1",
	}, func(k string) (string, bool) {
		if k == EnvWorkflowsEndpoint {
			return srv.URL, true
		}
		return "", false
	})
	if err != nil {
		t.Fatalf("LoadConfigFromLookup: %v", err)
	}
	fc := bridgeboot.NewFaultChecker(srv.URL)
	gb := NewGCPBackend(cfg, fc)
	p, _ := newTestPipelineHandler(t, false, gb)

	rStart := doSFNRPC(t, p, "AWSStepFunctions.StartExecution", map[string]any{
		"stateMachineArn": "arn:aws:states:us-east-1:000000000000:stateMachine:wf1",
		"name":            "e1",
		"input":           `{"waitForCallback":true}`,
	})
	if rStart.Code != http.StatusOK {
		t.Fatalf("GCP StartExecution = %d %s", rStart.Code, rStart.Body.String())
	}
	var startDoc map[string]any
	_ = json.Unmarshal(rStart.Body.Bytes(), &startDoc)
	tok := startDoc["taskToken"].(string)
	execARN := startDoc["executionArn"].(string)

	rCB := doSFNRPC(t, p, "AWSStepFunctions.SendTaskSuccess", map[string]any{
		"taskToken": tok,
		"output":    `{"ok":true}`,
	})
	if rCB.Code != http.StatusOK {
		t.Fatalf("GCP SendTaskSuccess = %d %s", rCB.Code, rCB.Body.String())
	}

	rHist := doSFNRPC(t, p, "AmazonStatesService.GetExecutionHistory", map[string]any{
		"executionArn": execARN,
	})
	if rHist.Code != http.StatusOK || !strings.Contains(rHist.Body.String(), "TaskStateEntered") {
		t.Fatalf("GCP GetExecutionHistory = %d %s", rHist.Code, rHist.Body.String())
	}

	// Fault injection test
	faultActive = true
	rFault := doSFNRPC(t, p, "AWSStepFunctions.StartExecution", map[string]any{
		"stateMachineArn": "arn:aws:states:us-east-1:000000000000:stateMachine:wf1",
		"name":            "e2",
		"input":           `{}`,
	})
	if rFault.Code != http.StatusTooManyRequests || rFault.Header().Get("X-Bridge-Error-Origin") != "gcp-quota" {
		t.Fatalf("GCP fault injection = %d headers=%v body=%s", rFault.Code, rFault.Header(), rFault.Body.String())
	}
}

func TestTaskTokenRejectsUnsignedAndVersionZeroJSONWithCallbackURL(t *testing.T) {
	var ssrfHits atomic.Int32
	trapSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ssrfHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer trapSrv.Close()

	var cbHits atomic.Int32
	wfSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/executions") && r.Method == http.MethodPost {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name":       "projects/demo-project/locations/us-central1/workflows/wf1/executions/exec-1",
				"state":      "ACTIVE",
				"callbackId": "cb-1",
				"startTime":  "2026-11-29T10:00:00Z",
			})
			return
		}
		if strings.HasPrefix(r.URL.Path, "/_mockgcp/workflows/callbacks/") {
			cbHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"state": "SUCCEEDED"})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer wfSrv.Close()

	cfg, err := LoadConfigFromLookup(bridgecore.Config{
		BridgeName:   "workflows-stepfunctions",
		AuthMode:     auth.AuthModeWorkloadPassthrough,
		GCPProjectID: "demo-project",
		GCPRegion:    "us-central1",
	}, func(k string) (string, bool) {
		switch k {
		case EnvWorkflowsEndpoint:
			return wfSrv.URL, true
		case EnvTaskTokenSecret:
			return "test-secret-for-hmac-verification", true
		default:
			return "", false
		}
	})
	if err != nil {
		t.Fatalf("LoadConfigFromLookup: %v", err)
	}
	gb := NewGCPBackend(cfg, nil)
	p, _ := newTestPipelineHandler(t, false, gb)

	rStart := doSFNRPC(t, p, "AWSStepFunctions.StartExecution", map[string]any{
		"stateMachineArn": "arn:aws:states:us-east-1:000000000000:stateMachine:wf1",
		"name":            "ssrf-exec",
		"input":           `{"waitForCallback":true}`,
	})
	if rStart.Code != http.StatusOK {
		t.Fatalf("StartExecution = %d %s", rStart.Code, rStart.Body.String())
	}
	var startDoc map[string]any
	_ = json.Unmarshal(rStart.Body.Bytes(), &startDoc)
	execARN := startDoc["executionArn"].(string)

	forgedPayloads := []struct {
		name string
		body map[string]any
	}{
		{
			name: "unsigned_v1",
			body: map[string]any{
				"v":           1,
				"execArn":     execARN,
				"callbackUrl": trapSrv.URL + "/ssrf",
				"sig":         "",
			},
		},
		{
			name: "version_zero",
			body: map[string]any{
				"v":           0,
				"execArn":     execARN,
				"callbackUrl": trapSrv.URL + "/ssrf",
				"sig":         "abc",
			},
		},
		{
			name: "missing_exec_arn",
			body: map[string]any{
				"v":           1,
				"execArn":     "",
				"callbackUrl": trapSrv.URL + "/ssrf",
				"sig":         "deadbeef",
			},
		},
	}

	for _, tc := range forgedPayloads {
		raw, _ := json.Marshal(tc.body)
		forgedTok := base64.URLEncoding.EncodeToString(raw)

		rSucc := doSFNRPC(t, p, "AWSStepFunctions.SendTaskSuccess", map[string]any{
			"taskToken": forgedTok,
			"output":    `{"pwned":true}`,
		})
		if rSucc.Code != http.StatusBadRequest || !strings.Contains(rSucc.Body.String(), "InvalidToken") {
			t.Fatalf("%s SendTaskSuccess = %d %s, want 400 InvalidToken", tc.name, rSucc.Code, rSucc.Body.String())
		}

		rFail := doSFNRPC(t, p, "AWSStepFunctions.SendTaskFailure", map[string]any{
			"taskToken": forgedTok,
			"error":     "Exploit",
			"cause":     "ssrf",
		})
		if rFail.Code != http.StatusBadRequest || !strings.Contains(rFail.Body.String(), "InvalidToken") {
			t.Fatalf("%s SendTaskFailure = %d %s, want 400 InvalidToken", tc.name, rFail.Code, rFail.Body.String())
		}
	}

	// Even a properly HMAC-signed token pointing at trapSrv must be rejected and never dialed.
	signedTrapTok, err := gb.codec.Seal(TokenPayload{
		ExecARN:     execARN,
		CallbackURL: trapSrv.URL + "/signed-ssrf",
		CallbackID:  "cb-1",
	})
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	rSignedTrap := doSFNRPC(t, p, "AWSStepFunctions.SendTaskSuccess", map[string]any{
		"taskToken": signedTrapTok,
		"output":    `{"ok":true}`,
	})
	if rSignedTrap.Code != http.StatusBadRequest || !strings.Contains(rSignedTrap.Body.String(), "InvalidToken") {
		t.Fatalf("signed trap token = %d %s, want 400 InvalidToken", rSignedTrap.Code, rSignedTrap.Body.String())
	}

	if ssrfHits.Load() != 0 {
		t.Fatalf("SSRF trap server received %d outbound requests, want 0", ssrfHits.Load())
	}
	if cbHits.Load() != 0 {
		t.Fatalf("legitimate callback server received %d requests, want 0", cbHits.Load())
	}
}

func TestCallbackReplayReturnsTaskTimedOut(t *testing.T) {
	runReplayCases := func(t *testing.T, p http.Handler) {
		t.Helper()
		smARN := "arn:aws:states:us-east-1:000000000000:stateMachine:replay-wf"

		// Case 1: waitForCallback -> SendTaskSuccess (200) -> SendTaskFailure (400 TaskTimedOut) & SendTaskSuccess replay (400 TaskTimedOut)
		rStart := doSFNRPC(t, p, "AWSStepFunctions.StartExecution", map[string]any{
			"stateMachineArn": smARN,
			"name":            "cb-replay-1",
			"input":           `{"waitForCallback":true}`,
		})
		if rStart.Code != http.StatusOK {
			t.Fatalf("StartExecution = %d %s", rStart.Code, rStart.Body.String())
		}
		var doc1 map[string]any
		_ = json.Unmarshal(rStart.Body.Bytes(), &doc1)
		execARN1 := doc1["executionArn"].(string)
		tok1 := doc1["taskToken"].(string)

		if r := doSFNRPC(t, p, "AWSStepFunctions.SendTaskSuccess", map[string]any{
			"taskToken": tok1,
			"output":    `{"done":true}`,
		}); r.Code != http.StatusOK {
			t.Fatalf("first SendTaskSuccess = %d %s", r.Code, r.Body.String())
		}

		if r := doSFNRPC(t, p, "AWSStepFunctions.SendTaskFailure", map[string]any{
			"taskToken": tok1,
			"error":     "LateFail",
			"cause":     "replay",
		}); r.Code != http.StatusBadRequest || !strings.Contains(r.Body.String(), "TaskTimedOut") {
			t.Fatalf("replay SendTaskFailure = %d %s, want 400 TaskTimedOut", r.Code, r.Body.String())
		}

		if r := doSFNRPC(t, p, "AWSStepFunctions.SendTaskSuccess", map[string]any{
			"taskToken": tok1,
			"output":    `{"done":false}`,
		}); r.Code != http.StatusBadRequest || !strings.Contains(r.Body.String(), "TaskTimedOut") {
			t.Fatalf("replay SendTaskSuccess = %d %s, want 400 TaskTimedOut", r.Code, r.Body.String())
		}

		rDesc := doSFNRPC(t, p, "AWSStepFunctions.DescribeExecution", map[string]any{
			"executionArn": execARN1,
		})
		if rDesc.Code != http.StatusOK || !strings.Contains(rDesc.Body.String(), `"SUCCEEDED"`) {
			t.Fatalf("DescribeExecution after replay = %d %s, want SUCCEEDED", rDesc.Code, rDesc.Body.String())
		}

		// Case 2: fallback base64url(execArn) on non-callback execution -> first SendTaskSuccess (200), replay (400 TaskTimedOut)
		rNoCB := doSFNRPC(t, p, "AWSStepFunctions.StartExecution", map[string]any{
			"stateMachineArn": smARN,
			"name":            "nocb-replay-1",
			"input":           `{"orderId":"ord-1"}`,
		})
		if rNoCB.Code != http.StatusOK {
			t.Fatalf("no-cb StartExecution = %d %s", rNoCB.Code, rNoCB.Body.String())
		}
		var doc2 map[string]any
		_ = json.Unmarshal(rNoCB.Body.Bytes(), &doc2)
		execARN2 := doc2["executionArn"].(string)
		fallbackTok := base64.URLEncoding.EncodeToString([]byte(execARN2))

		if r := doSFNRPC(t, p, "AWSStepFunctions.SendTaskSuccess", map[string]any{
			"taskToken": fallbackTok,
			"output":    `{"approved":true}`,
		}); r.Code != http.StatusBadRequest || !strings.Contains(r.Body.String(), "InvalidToken") {
			t.Fatalf("unsigned fallback SendTaskSuccess = %d %s, want 400 InvalidToken", r.Code, r.Body.String())
		}
	}

	t.Run("MemoryBackend", func(t *testing.T) {
		p, _ := newTestPipelineHandler(t, false, nil)
		runReplayCases(t, p)
	})

	t.Run("GCPBackend", func(t *testing.T) {
		var seq atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/executions") && r.Method == http.MethodPost {
				raw, _ := json.Marshal(r.Body)
				_ = raw
				var reqBody struct {
					Argument string `json:"argument"`
				}
				_ = json.NewDecoder(r.Body).Decode(&reqBody)
				id := seq.Add(1)
				w.Header().Set("Content-Type", "application/json")
				if strings.Contains(reqBody.Argument, "waitForCallback") {
					_ = json.NewEncoder(w).Encode(map[string]any{
						"name":       fmt.Sprintf("projects/demo-project/locations/us-central1/workflows/replay-wf/executions/exec-%d", id),
						"state":      "ACTIVE",
						"callbackId": fmt.Sprintf("cb-%d", id),
						"startTime":  "2026-11-29T10:00:00Z",
					})
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"name":      fmt.Sprintf("projects/demo-project/locations/us-central1/workflows/replay-wf/executions/exec-%d", id),
					"state":     "SUCCEEDED",
					"result":    `{"ok":true}`,
					"startTime": "2026-11-29T10:00:00Z",
					"endTime":   "2026-11-29T10:00:01Z",
				})
				return
			}
			if strings.HasPrefix(r.URL.Path, "/_mockgcp/workflows/callbacks/") && r.Method == http.MethodPost {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{"state": "SUCCEEDED"})
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		defer srv.Close()

		cfg, err := LoadConfigFromLookup(bridgecore.Config{
			BridgeName:   "workflows-stepfunctions",
			AuthMode:     auth.AuthModeWorkloadPassthrough,
			GCPProjectID: "demo-project",
			GCPRegion:    "us-central1",
		}, func(k string) (string, bool) {
			if k == EnvWorkflowsEndpoint {
				return srv.URL, true
			}
			return "", false
		})
		if err != nil {
			t.Fatalf("LoadConfigFromLookup: %v", err)
		}
		gb := NewGCPBackend(cfg, nil)
		p, _ := newTestPipelineHandler(t, false, gb)
		runReplayCases(t, p)
	})
}

func TestStartExecutionConcurrentIdempotencyNoTOCTOU(t *testing.T) {
	var upstreamCreates atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/executions") && r.Method == http.MethodPost {
			id := upstreamCreates.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name":      fmt.Sprintf("projects/demo-project/locations/us-central1/workflows/race-wf/executions/exec-%d", id),
				"state":     "SUCCEEDED",
				"result":    `{"ok":true}`,
				"startTime": "2026-11-29T10:00:00Z",
				"endTime":   "2026-11-29T10:00:01Z",
			})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	cfg, err := LoadConfigFromLookup(bridgecore.Config{
		BridgeName:   "workflows-stepfunctions",
		AuthMode:     auth.AuthModeWorkloadPassthrough,
		GCPProjectID: "demo-project",
		GCPRegion:    "us-central1",
	}, func(k string) (string, bool) {
		if k == EnvWorkflowsEndpoint {
			return srv.URL, true
		}
		return "", false
	})
	if err != nil {
		t.Fatalf("LoadConfigFromLookup: %v", err)
	}
	gb := NewGCPBackend(cfg, nil)
	p, _ := newTestPipelineHandler(t, false, gb)
	smARN := "arn:aws:states:us-east-1:000000000000:stateMachine:race-wf"

	// Subtest 1: 10 goroutines with differing inputs -> 1 create, 1 OK, 9 ExecutionAlreadyExists
	const workers = 10
	var okCount, alreadyExistsCount atomic.Int32
	startCh := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startCh
			rr := doSFNRPC(t, p, "AWSStepFunctions.StartExecution", map[string]any{
				"stateMachineArn": smARN,
				"name":            "toctou-diff-1",
				"input":           fmt.Sprintf(`{"worker":%d}`, idx),
			})
			switch {
			case rr.Code == http.StatusOK:
				okCount.Add(1)
			case rr.Code == http.StatusBadRequest && strings.Contains(rr.Body.String(), "ExecutionAlreadyExists"):
				alreadyExistsCount.Add(1)
			default:
				t.Errorf("unexpected response: %d %s", rr.Code, rr.Body.String())
			}
		}(i)
	}
	close(startCh)
	wg.Wait()

	if upstreamCreates.Load() != 1 || okCount.Load() != 1 || alreadyExistsCount.Load() != 9 {
		t.Fatalf("differing concurrent StartExecution: upstreamCreates=%d ok=%d alreadyExists=%d (want 1, 1, 9)",
			upstreamCreates.Load(), okCount.Load(), alreadyExistsCount.Load())
	}

	// Subtest 2: 10 goroutines with identical inputs -> 1 create, 10 OK
	upstreamCreates.Store(0)
	okCount.Store(0)
	startCh2 := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startCh2
			rr := doSFNRPC(t, p, "AWSStepFunctions.StartExecution", map[string]any{
				"stateMachineArn": smARN,
				"name":            "toctou-same-1",
				"input":           `{"same":true}`,
			})
			if rr.Code == http.StatusOK {
				okCount.Add(1)
			} else {
				t.Errorf("identical concurrent StartExecution failed: %d %s", rr.Code, rr.Body.String())
			}
		}()
	}
	close(startCh2)
	wg.Wait()

	if upstreamCreates.Load() != 1 || okCount.Load() != 10 {
		t.Fatalf("identical concurrent StartExecution: upstreamCreates=%d ok=%d (want 1, 10)",
			upstreamCreates.Load(), okCount.Load())
	}
}

func TestGCPBackendListExecutionsPropagatesTransportError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	endpoint := srv.URL
	srv.Close()

	cfg, err := LoadConfigFromLookup(bridgecore.Config{
		BridgeName:   "workflows-stepfunctions",
		AuthMode:     auth.AuthModeWorkloadPassthrough,
		GCPProjectID: "demo-project",
		GCPRegion:    "us-central1",
	}, func(k string) (string, bool) {
		if k == EnvWorkflowsEndpoint {
			return endpoint, true
		}
		return "", false
	})
	if err != nil {
		t.Fatalf("LoadConfigFromLookup: %v", err)
	}
	gb := NewGCPBackend(cfg, nil)
	p, _ := newTestPipelineHandler(t, false, gb)

	rList := doSFNRPC(t, p, "AWSStepFunctions.ListExecutions", map[string]any{
		"stateMachineArn": "arn:aws:states:us-east-1:000000000000:stateMachine:wf1",
	})
	if rList.Code != http.StatusServiceUnavailable || !strings.Contains(rList.Body.String(), "ServiceUnavailable") {
		t.Fatalf("ListExecutions on closed upstream = %d %s, want 503 ServiceUnavailable", rList.Code, rList.Body.String())
	}
}

func TestStopExecutionWinsOverInFlightCallbackRace(t *testing.T) {
	for _, tc := range []struct {
		name     string
		failMode bool
	}{
		{name: "SendTaskSuccess_vs_StopExecution", failMode: false},
		{name: "SendTaskFailure_vs_StopExecution", failMode: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cbEntered := make(chan struct{})
			cbRelease := make(chan struct{})
			var cbOnce sync.Once

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.Contains(r.URL.Path, "/callbacks/"):
					cbOnce.Do(func() { close(cbEntered) })
					<-cbRelease
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"ok":true}`))
				case strings.HasSuffix(r.URL.Path, ":cancel"):
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"state":"CANCELLED"}`))
				case strings.HasSuffix(r.URL.Path, "/executions"):
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"name":"projects/demo-project/locations/us-central1/workflows/wf1/executions/exec-1","state":"ACTIVE"}`))
				default:
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{}`))
				}
			}))
			defer srv.Close()

			cfg, err := LoadConfigFromLookup(bridgecore.Config{
				BridgeName:   "workflows-stepfunctions",
				AuthMode:     auth.AuthModeWorkloadPassthrough,
				GCPProjectID: "demo-project",
				GCPRegion:    "us-central1",
			}, func(k string) (string, bool) {
				if k == EnvWorkflowsEndpoint {
					return srv.URL, true
				}
				return "", false
			})
			if err != nil {
				t.Fatal(err)
			}
			gb := NewGCPBackend(cfg, nil)
			smARN := "arn:aws:states:us-east-1:000000000000:stateMachine:wf1"
			rec, err := gb.StartExecution(t.Context(), StartExecutionInput{
				StateMachineARN: smARN,
				Name:            "race-exec-1",
				Input:           `{"waitForCallback":true}`,
			})
			if err != nil {
				t.Fatalf("StartExecution: %v", err)
			}
			// Ensure CallbackURL is set to the mock server callback endpoint.
			gb.store.Update(rec.ExecutionARN, func(r *ExecutionRecord) {
				r.CallbackURL = srv.URL + "/_mockgcp/workflows/callbacks/cb-race-1"
			})
			tok, err := gb.codec.Seal(TokenPayload{
				ExecARN:     rec.ExecutionARN,
				CallbackID:  rec.CallbackID,
				CallbackURL: srv.URL + "/_mockgcp/workflows/callbacks/cb-race-1",
			})
			if err != nil {
				t.Fatal(err)
			}

			cbErrCh := make(chan error, 1)
			go func() {
				if tc.failMode {
					cbErrCh <- gb.SendTaskFailure(t.Context(), tok, "Err", "Cause")
				} else {
					cbErrCh <- gb.SendTaskSuccess(t.Context(), tok, `{"done":true}`)
				}
			}()

			<-cbEntered
			if _, err := gb.StopExecution(t.Context(), rec.ExecutionARN, "UserAbort", "aborted by operator"); err != nil {
				t.Fatalf("StopExecution: %v", err)
			}
			close(cbRelease)

			cbErr := <-cbErrCh
			if cbErr == nil {
				t.Fatalf("expected callback after StopExecution to return error, got nil")
			}

			desc, err := gb.DescribeExecution(t.Context(), rec.ExecutionARN)
			if err != nil {
				t.Fatalf("DescribeExecution: %v", err)
			}
			if desc.Status != "ABORTED" || desc.Error != "UserAbort" {
				t.Fatalf("execution status overwritten after StopExecution: got status=%q error=%q, want ABORTED/UserAbort", desc.Status, desc.Error)
			}
		})
	}
}

func TestWorkflowsDirectJSONErrorOrigins(t *testing.T) {
	rrAWS := httptest.NewRecorder()
	writeAWSJSON10(rrAWS, http.StatusBadRequest, map[string]string{"message": "bad"})
	if rrAWS.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeValidation) {
		t.Fatalf("writeAWSJSON10(400) origin = %q, want bridge-validation", rrAWS.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}

	rrPlain := httptest.NewRecorder()
	writePlainJSON(rrPlain, http.StatusServiceUnavailable, map[string]string{"error": "unavailable"})
	if rrPlain.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginGCPBackend) {
		t.Fatalf("writePlainJSON(503) origin = %q, want gcp-backend", rrPlain.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}
}

func TestGCPBackendCreateAndUpdateStateMachineTranspilesASLAndWaitsLRO(t *testing.T) {
	var (
		mu             sync.Mutex
		createdSource  string
		updatedSource  string
		opPolls        atomic.Int32
		upstreamCalled atomic.Int32
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamCalled.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/projects/demo-project/locations/us-central1/workflows":
			var body struct {
				Description    string `json:"description"`
				SourceContents string `json:"sourceContents"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			mu.Lock()
			createdSource = body.SourceContents
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name": "projects/demo-project/locations/us-central1/operations/op-create-1",
				"done": false,
			})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/projects/demo-project/locations/us-central1/operations/op-create-1":
			n := opPolls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name": "projects/demo-project/locations/us-central1/operations/op-create-1",
				"done": n >= 2,
			})
		case r.Method == http.MethodPatch && r.URL.Path == "/v1/projects/demo-project/locations/us-central1/workflows/c11-wf":
			var body struct {
				SourceContents string `json:"sourceContents"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			mu.Lock()
			updatedSource = body.SourceContents
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name": "projects/demo-project/locations/us-central1/operations/op-patch-1",
				"done": true,
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cfg, err := LoadConfigFromLookup(bridgecore.Config{
		BridgeName:   "workflows-stepfunctions",
		AuthMode:     auth.AuthModeWorkloadPassthrough,
		GCPProjectID: "demo-project",
		GCPRegion:    "us-central1",
	}, func(k string) (string, bool) {
		switch k {
		case EnvWorkflowsEndpoint, EnvWorkflowsAdminEndpoint:
			return srv.URL, true
		default:
			return "", false
		}
	})
	if err != nil {
		t.Fatalf("LoadConfigFromLookup: %v", err)
	}
	gb := NewGCPBackend(cfg, nil)
	p, _ := newTestPipelineHandler(t, true, gb)

	aslCreate := `{"Comment":"C-11 Cohort ASL","StartAt":"Done","States":{"Done":{"Type":"Pass","Result":{"ok":true},"End":true}}}`
	rCreate := doSFNRPC(t, p, "AWSStepFunctions.CreateStateMachine", map[string]any{
		"name":       "c11-wf",
		"definition": aslCreate,
		"roleArn":    "arn:aws:iam::000000000000:role/cohort-sfn",
	})
	if rCreate.Code != http.StatusOK {
		t.Fatalf("CreateStateMachine = %d %s", rCreate.Code, rCreate.Body.String())
	}
	if opPolls.Load() < 2 {
		t.Fatalf("expected CreateStateMachine to poll LRO until done=true, got polls=%d", opPolls.Load())
	}

	mu.Lock()
	srcC := createdSource
	mu.Unlock()
	if strings.HasPrefix(strings.TrimSpace(srcC), "{") {
		t.Fatalf("expected transpiled Cloud Workflows YAML in sourceContents, got raw JSON: %s", srcC)
	}
	if !strings.Contains(srcC, "main:\n") || !strings.Contains(srcC, "steps:\n") || !strings.Contains(srcC, "Done:") {
		t.Fatalf("unexpected Cloud Workflows YAML in CreateStateMachine sourceContents:\n%s", srcC)
	}

	aslUpdate := `{"StartAt":"StepTwo","States":{"StepTwo":{"Type":"Succeed"}}}`
	rUpdate := doSFNRPC(t, p, "AWSStepFunctions.UpdateStateMachine", map[string]any{
		"stateMachineArn": "arn:aws:states:us-east-1:000000000000:stateMachine:c11-wf",
		"definition":      aslUpdate,
	})
	if rUpdate.Code != http.StatusOK {
		t.Fatalf("UpdateStateMachine = %d %s", rUpdate.Code, rUpdate.Body.String())
	}
	mu.Lock()
	srcU := updatedSource
	mu.Unlock()
	if strings.HasPrefix(strings.TrimSpace(srcU), "{") || !strings.Contains(srcU, "main:\n") || !strings.Contains(srcU, "StepTwo:") {
		t.Fatalf("unexpected Cloud Workflows YAML in UpdateStateMachine sourceContents:\n%s", srcU)
	}

	// Invalid ASL definition must fail closed with 400 InvalidDefinition before hitting upstream.
	beforeHits := upstreamCalled.Load()
	rBad := doSFNRPC(t, p, "AWSStepFunctions.CreateStateMachine", map[string]any{
		"name":       "bad-wf",
		"definition": `{not-asl}`,
		"roleArn":    "arn:aws:iam::000000000000:role/cohort-sfn",
	})
	if rBad.Code != http.StatusBadRequest || !strings.Contains(rBad.Body.String(), "InvalidDefinition") {
		t.Fatalf("invalid ASL CreateStateMachine = %d %s, want 400 InvalidDefinition", rBad.Code, rBad.Body.String())
	}
	if upstreamCalled.Load() != beforeHits {
		t.Fatalf("expected invalid ASL to fail before upstream call, got hits %d -> %d", beforeHits, upstreamCalled.Load())
	}
}

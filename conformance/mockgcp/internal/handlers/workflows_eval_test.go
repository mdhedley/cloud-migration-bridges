package handlers

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/conformance/mockgcp/internal/state"
)

func TestParseWorkflowYAMLValidationRejectsBadSyntax(t *testing.T) {
	badCases := []struct {
		name string
		yaml string
		want string
	}{
		{"empty", "", "empty"},
		{"missing_main", "helper:\n  steps:\n    - s1:\n        return: 1\n", "missing required 'main'"},
		{"dup_step", "main:\n  steps:\n    - s1:\n        assign:\n          - x: 1\n    - s1:\n        return: ${x}\n", "duplicate step name"},
		{"unknown_field", "main:\n  steps:\n    - s1:\n        bogus: 123\n", "unknown step field"},
		{"unknown_call", "main:\n  steps:\n    - s1:\n        call: nonexistent.fn\n", "unknown call target"},
		{"dangling_next", "main:\n  steps:\n    - s1:\n        next: missing_step\n", "does not exist"},
		{"bad_expr", "main:\n  steps:\n    - s1:\n        return: ${1 + }\n", "unexpected token"},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseWorkflowYAML(tc.yaml)
			if err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q missing %q", err.Error(), tc.want)
			}
		})
	}
}

func TestEvalWorkflowBuiltinsAndTimeParse(t *testing.T) {
	wfYAML := `
main:
  params: [input]
  steps:
    - compute:
        assign:
          - t_str: ${get_type(input.s)}
          - t_int: ${get_type(input.n)}
          - t_dbl: ${get_type(input.f)}
          - t_bool: ${get_type(input.b)}
          - def_miss: '${default(input.missing.deep, "fallback")}'
          - b64: ${base64.encode(text.encode(input.s))}
          - b64d: ${text.decode(base64.decode(b64))}
          - sha: ${hex.encode(hash.sha256(text.encode("hello")))}
          - md5v: ${hex.encode(hash.md5(text.encode("hello")))}
          - js_s: '${json.encode_to_string({"k": 1})}'
          - js_d: ${json.decode(js_s)}
          - split_v: '${text.split("a,b,c", ",")}'
          - regex_ok: '${text.match_regex("ord-123", "^ord-.*$")}'
          - ts_frac: '${time.parse("2026-01-01T00:00:00.500Z") > time.parse("2026-01-01T00:00:00Z")}'
          - ts_tz: '${time.parse("2026-01-01T02:00:00+02:00") == time.parse("2026-01-01T00:00:00Z")}'
          - uid: ${uuid.generate()}
          - env_id: '${sys.get_env("GOOGLE_CLOUD_WORKFLOW_EXECUTION_ID")}'
          - merged: '${map.merge({"a": 1, "b": 2}, {"b": 9, "c": 3})}'
          - math_v: ${math.floor(3.9) + math.ceil(1.1) + math.abs(-2)}
          - list_v: ${list.concat([1, 2], [3])}
    - done:
        return:
          t_str: ${t_str}
          t_int: ${t_int}
          t_dbl: ${t_dbl}
          t_bool: ${t_bool}
          def_miss: ${def_miss}
          b64d: ${b64d}
          sha: ${sha}
          md5v: ${md5v}
          js_d: ${js_d}
          split_len: ${len(split_v)}
          regex_ok: ${regex_ok}
          ts_frac: ${ts_frac}
          ts_tz: ${ts_tz}
          uid_len: ${len(text.split(uid, "-"))}
          env_id: ${env_id}
          merged: ${merged}
          math_v: ${math_v}
          list_v: ${list_v}
`
	prog, err := ParseWorkflowYAML(wfYAML)
	if err != nil {
		t.Fatalf("ParseWorkflowYAML: %v", err)
	}
	inVal, err := decodeJSONPreservingInts([]byte(`{"s":"world","n":42,"f":3.5,"b":true}`))
	if err != nil {
		t.Fatal(err)
	}
	rt := &evalRuntime{
		prog:     prog,
		execName: "exec-builtins-1",
		env:      map[string]string{"GOOGLE_CLOUD_WORKFLOW_EXECUTION_ID": "exec-builtins-1"},
	}
	out, execErr, _ := rt.run(inVal)
	if execErr != nil {
		t.Fatalf("unexpected execErr: %+v", execErr)
	}
	m := out.(map[string]any)
	if m["t_str"] != "string" || m["t_int"] != "integer" || m["t_dbl"] != "double" || m["t_bool"] != "boolean" {
		t.Fatalf("unexpected types: %+v", m)
	}
	if m["def_miss"] != "fallback" || m["b64d"] != "world" {
		t.Fatalf("unexpected default/base64: %+v", m)
	}
	if m["sha"] != "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824" {
		t.Fatalf("sha256 mismatch: %v", m["sha"])
	}
	if m["md5v"] != "5d41402abc4b2a76b9719d911017c592" {
		t.Fatalf("md5 mismatch: %v", m["md5v"])
	}
	if m["regex_ok"] != true || m["ts_frac"] != true || m["ts_tz"] != true {
		t.Fatalf("unexpected regex/time assertions: %+v", m)
	}
	if m["uid_len"] != int64(5) || m["split_len"] != int64(3) || m["math_v"] != int64(7) {
		t.Fatalf("unexpected numeric outputs: %+v", m)
	}
}

func TestEvalWorkflowRejectsUnsharedParallelMutation(t *testing.T) {
	wfYAML := `
main:
  params: [input]
  steps:
    - init:
        assign:
          - outer: 1
    - par:
        parallel:
          branches:
            - b0:
                steps:
                  - bad_assign:
                      assign:
                        - outer: 2
    - done:
        return: ${outer}
`
	prog, err := ParseWorkflowYAML(wfYAML)
	if err != nil {
		t.Fatalf("ParseWorkflowYAML: %v", err)
	}
	rt := &evalRuntime{prog: prog, execName: "exec-par-err"}
	_, execErr, _ := rt.run(map[string]any{})
	if execErr == nil || !strings.Contains(execErr.Context, "unshared outer variable") {
		t.Fatalf("expected unshared variable error, got %+v", execErr)
	}
}

func TestWorkflowsHandlerHTTPRetryCatchAndCallbackContinuation(t *testing.T) {
	var attempts atomic.Int32
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/retry-ok" {
			n := attempts.Add(1)
			if n < 3 {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"Error":"TransientErr","Cause":"try again"}`))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"ok","attempt":3}`))
			return
		}
		http.NotFound(w, r)
	}))
	defer worker.Close()

	h := NewWorkflowsHandler(&state.Stats{})

	// 1. Register workflow with retry + http.post + subworkflow + callback wait + continuation
	wfYAML := `
main:
  params: [input]
  steps:
    - try_call:
        try:
          steps:
            - post_worker:
                call: http.post
                args:
                  url: ` + worker.URL + `/retry-ok
                  body: ${input}
                result: http_res
        retry:
          predicate: '${default(map.get(default(map.get(e, "body"), {}), "Error"), "") == "TransientErr"}'
          max_retries: 3
          backoff:
            initial_delay: 1
            max_delay: 5
            multiplier: 2
    - check_cb:
        switch:
          - condition: ${default(input.useCallback, false)}
            next: do_cb
        next: finish_direct
    - finish_direct:
        return: ${http_res.body}
    - do_cb:
        steps:
          - mk_cb:
              call: events.create_callback_endpoint
              args:
                http_callback_method: POST
              result: cb
          - wait_cb:
              call: events.await_callback
              args:
                callback: ${cb}
                timeout: 60
              result: cb_out
          - done_cb:
              return: '${map.merge(http_res.body, {"callbackData": cb_out})}'
`
	createReqBody, _ := json.Marshal(map[string]any{"sourceContents": wfYAML})
	reqCreate := httptest.NewRequest(http.MethodPost, "/v1/projects/p1/locations/us-central1/workflows?workflowId=wf-eval", bytes.NewReader(createReqBody))
	rrCreate := httptest.NewRecorder()
	h.Handle(rrCreate, reqCreate)
	if rrCreate.Code != http.StatusOK {
		t.Fatalf("createWorkflow = %d %s", rrCreate.Code, rrCreate.Body.String())
	}

	// 2. Direct execution (hits 2 retries then succeeds)
	execBody1, _ := json.Marshal(map[string]any{"argument": `{"orderId":"o-1"}`})
	reqExec1 := httptest.NewRequest(http.MethodPost, "/v1/projects/p1/locations/us-central1/workflows/wf-eval/executions", bytes.NewReader(execBody1))
	rrExec1 := httptest.NewRecorder()
	h.Handle(rrExec1, reqExec1)
	if rrExec1.Code != http.StatusOK {
		t.Fatalf("createExecution1 = %d %s", rrExec1.Code, rrExec1.Body.String())
	}
	var ex1 workflowExecution
	if err := json.Unmarshal(rrExec1.Body.Bytes(), &ex1); err != nil {
		t.Fatal(err)
	}
	if ex1.State != "SUCCEEDED" || !strings.Contains(ex1.Result, `"status":"ok"`) {
		t.Fatalf("unexpected ex1: %+v", ex1)
	}
	if attempts.Load() != 3 {
		t.Fatalf("expected 3 attempts, got %d", attempts.Load())
	}

	// 3. Callback execution pauses ACTIVE, then resumes & completes post-callback step
	attempts.Store(3) // succeed immediately
	execBody2, _ := json.Marshal(map[string]any{"argument": `{"useCallback":true}`})
	reqExec2 := httptest.NewRequest(http.MethodPost, "/v1/projects/p1/locations/us-central1/workflows/wf-eval/executions", bytes.NewReader(execBody2))
	rrExec2 := httptest.NewRecorder()
	h.Handle(rrExec2, reqExec2)
	if rrExec2.Code != http.StatusOK {
		t.Fatalf("createExecution2 = %d %s", rrExec2.Code, rrExec2.Body.String())
	}
	var ex2 workflowExecution
	_ = json.Unmarshal(rrExec2.Body.Bytes(), &ex2)
	if ex2.State != "ACTIVE" || ex2.CallbackID == "" {
		t.Fatalf("expected ACTIVE with CallbackID, got %+v", ex2)
	}

	reqCB := httptest.NewRequest(http.MethodPost, "/_mockgcp/workflows/callbacks/"+ex2.CallbackID, strings.NewReader(`{"approved":true}`))
	rrCB := httptest.NewRecorder()
	h.Handle(rrCB, reqCB)
	if rrCB.Code != http.StatusOK {
		t.Fatalf("handleCallback = %d %s", rrCB.Code, rrCB.Body.String())
	}
	var ex2Done workflowExecution
	_ = json.Unmarshal(rrCB.Body.Bytes(), &ex2Done)
	if ex2Done.State != "SUCCEEDED" || !strings.Contains(ex2Done.Result, `"approved":true`) || !strings.Contains(ex2Done.Result, `"status":"ok"`) {
		t.Fatalf("expected resumed SUCCEEDED with merged result, got %+v", ex2Done)
	}

	// 4. Verify fast-path still works when no workflow is registered
	reqFast := httptest.NewRequest(http.MethodPost, "/v1/projects/p1/locations/us-central1/workflows/unregistered-wf/executions", strings.NewReader(`{"argument":"{\"x\":1}"}`))
	rrFast := httptest.NewRecorder()
	h.Handle(rrFast, reqFast)
	if rrFast.Code != http.StatusOK || !strings.Contains(rrFast.Body.String(), "completed") {
		t.Fatalf("fast-path broken: %d %s", rrFast.Code, rrFast.Body.String())
	}
}

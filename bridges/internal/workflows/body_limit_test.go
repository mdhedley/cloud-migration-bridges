package workflows

import (
	"bytes"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func TestOversizedRequestBodyReturns413InsteadOfTruncation(t *testing.T) {
	p, _ := newTestPipelineHandler(t, true, nil)
	oversized := bytes.Repeat([]byte("x"), maxInboundBodyBytes+1)

	cases := []struct {
		name    string
		url     string
		headers map[string]string
	}{
		{
			name: "stepfunctions_start_execution",
			url:  "http://127.0.0.1:8093/",
			headers: map[string]string{
				"Content-Type": protocol.ContentTypeAWSJSON10,
				"X-Amz-Target": "AWSStepFunctions.StartExecution",
			},
		},
		{
			name: "logic_apps_trigger",
			url:  "http://127.0.0.1:8093/workflows/demo/triggers/manual/paths/invoke",
			headers: map[string]string{
				"Content-Type": "application/json",
			},
		},
		{
			name: "durable_orchestrator",
			url:  "http://127.0.0.1:8093/runtime/webhooks/durabletask/orchestrators/demo",
			headers: map[string]string{
				"Content-Type": "application/json",
			},
		},
		{
			name: "durable_raise_event",
			url:  "http://127.0.0.1:8093/runtime/webhooks/durabletask/instances/" + base64.URLEncoding.EncodeToString([]byte("exec-1")) + "/raiseEvent/approved",
			headers: map[string]string{
				"Content-Type": "application/json",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, tc.url, bytes.NewReader(oversized))
			for k, v := range tc.headers {
				req.Header.Set(k, v)
			}
			rr := httptest.NewRecorder()
			p.ServeHTTP(rr, req)
			if rr.Code != http.StatusRequestEntityTooLarge {
				t.Fatalf("status = %d, want 413 Request Entity Too Large (body=%s)", rr.Code, rr.Body.String())
			}
			if rr.Header().Get(errmap.HeaderBridgeErrorOrigin) == "" {
				t.Fatalf("missing %s header on 413 response", errmap.HeaderBridgeErrorOrigin)
			}
		})
	}
}

package errmap

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func TestStepFunctionsAWSJSON10ErrorMapping(t *testing.T) {
	cases := []struct {
		kind     ErrorKind
		wantType string
	}{
		{KindNotFound, "com.amazonaws.swf.service.v2.model#ExecutionDoesNotExist"},
		{KindContainerNotFound, "com.amazonaws.swf.service.v2.model#StateMachineDoesNotExist"},
		{KindAlreadyExists, "com.amazonaws.swf.service.v2.model#ExecutionAlreadyExists"},
		{KindInvalidArgument, "com.amazonaws.swf.service.v2.model#InvalidExecutionInput"},
		{KindLockLost, "com.amazonaws.swf.service.v2.model#TaskTimedOut"},
		{KindPermissionDenied, "com.amazonaws.swf.service.v2.model#AccessDeniedException"},
		{KindUnauthenticated, "com.amazonaws.swf.service.v2.model#InvalidSignatureException"},
	}

	for _, tc := range cases {
		wr := FormatAWSJSON(&DomainError{Kind: tc.kind, Message: "err-" + string(tc.kind)}, AWSJSONOptions{
			Service: AWSJSONStepFunctions,
		})
		if wr.StatusCode != http.StatusBadRequest {
			t.Errorf("%s status = %d, want 400", tc.kind, wr.StatusCode)
		}
		if ct := wr.Headers.Get("Content-Type"); ct != protocol.ContentTypeAWSJSON10 {
			t.Errorf("%s Content-Type = %q, want %q", tc.kind, ct, protocol.ContentTypeAWSJSON10)
		}
		var body map[string]any
		if err := json.Unmarshal(wr.Body, &body); err != nil {
			t.Fatalf("%s unmarshal: %v", tc.kind, err)
		}
		if body["__type"] != tc.wantType {
			t.Errorf("%s __type = %v, want %q", tc.kind, body["__type"], tc.wantType)
		}
	}

	// Explicit Code override is still prefixed with com.amazonaws.swf.service.v2.model# when no '#' present.
	ov := FormatAWSJSON(&DomainError{Kind: KindInvalidArgument, Code: "InvalidToken", Message: "bad token"}, AWSJSONOptions{
		Service: AWSJSONStepFunctions,
	})
	var ovBody map[string]any
	if err := json.Unmarshal(ov.Body, &ovBody); err != nil {
		t.Fatalf("unmarshal override: %v", err)
	}
	if ov.StatusCode != http.StatusBadRequest || ovBody["__type"] != "com.amazonaws.swf.service.v2.model#InvalidToken" {
		t.Fatalf("override = status %d body=%v", ov.StatusCode, ovBody)
	}
}

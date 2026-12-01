package errmap

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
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

func TestCognitoAWSJSON11ErrorMapping(t *testing.T) {
	cases := []struct {
		kind       ErrorKind
		wantStatus int
		wantType   string
	}{
		{KindNotFound, http.StatusBadRequest, "UserNotFoundException"},
		{KindAlreadyExists, http.StatusBadRequest, "UsernameExistsException"},
		{KindConditionalCheckFailed, http.StatusBadRequest, "UserNotConfirmedException"},
		{KindInvalidArgument, http.StatusBadRequest, "InvalidParameterException"},
		{KindThrottled, http.StatusBadRequest, "TooManyRequestsException"},
		{KindPermissionDenied, http.StatusBadRequest, "AccessDeniedException"},
		{KindUnauthenticated, http.StatusBadRequest, "NotAuthorizedException"},
		{KindExpiredToken, http.StatusBadRequest, "NotAuthorizedException"},
		{KindInternal, http.StatusInternalServerError, "InternalErrorException"},
	}

	for _, tc := range cases {
		wr := FormatAWSJSON(&DomainError{Kind: tc.kind, Message: "err-" + string(tc.kind)}, AWSJSONOptions{
			Service: AWSJSONCognitoIDP,
		})
		if wr.StatusCode != tc.wantStatus {
			t.Errorf("%s status = %d, want %d", tc.kind, wr.StatusCode, tc.wantStatus)
		}
		if ct := wr.Headers.Get("Content-Type"); ct != protocol.ContentTypeAWSJSON11 {
			t.Errorf("%s Content-Type = %q, want %q", tc.kind, ct, protocol.ContentTypeAWSJSON11)
		}
		var body map[string]any
		if err := json.Unmarshal(wr.Body, &body); err != nil {
			t.Fatalf("%s unmarshal: %v", tc.kind, err)
		}
		if body["__type"] != tc.wantType {
			t.Errorf("%s __type = %v, want %q", tc.kind, body["__type"], tc.wantType)
		}
	}

	// Cognito Identity Pool error mapping.
	idCases := []struct {
		kind     ErrorKind
		wantType string
	}{
		{KindNotFound, "ResourceNotFoundException"},
		{KindAlreadyExists, "ResourceConflictException"},
		{KindInvalidArgument, "InvalidParameterException"},
		{KindPermissionDenied, "NotAuthorizedException"},
		{KindUnauthenticated, "NotAuthorizedException"},
	}
	for _, tc := range idCases {
		wr := FormatAWSJSON(&DomainError{Kind: tc.kind, Message: "err"}, AWSJSONOptions{
			Service: AWSJSONCognitoIdentity,
		})
		if wr.StatusCode != http.StatusBadRequest {
			t.Errorf("cognito-identity %s status = %d, want 400", tc.kind, wr.StatusCode)
		}
		var body map[string]any
		if err := json.Unmarshal(wr.Body, &body); err != nil {
			t.Fatalf("cognito-identity %s unmarshal: %v", tc.kind, err)
		}
		if body["__type"] != tc.wantType {
			t.Errorf("cognito-identity %s __type = %v, want %q", tc.kind, body["__type"], tc.wantType)
		}
	}
}

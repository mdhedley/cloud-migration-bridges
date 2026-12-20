package secretskms

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
)

func TestSecretsManagerPropagatesJSONParseAndSizeErrors(t *testing.T) {
	h, _ := newTestSKHandler(t)

	for _, tc := range []struct {
		name       string
		target     string
		body       []byte
		wantStatus int
		wantCode   string
	}{
		{
			name:       "secretsmanager_malformed_json",
			target:     "secretsmanager.CreateSecret",
			body:       []byte(`{"Name": "broken"`),
			wantStatus: http.StatusBadRequest,
			wantCode:   "SerializationException",
		},
		{
			name:       "secretsmanager_trailing_garbage",
			target:     "secretsmanager.ListSecrets",
			body:       []byte(`{} garbage`),
			wantStatus: http.StatusBadRequest,
			wantCode:   "SerializationException",
		},
		{
			name:       "secretsmanager_non_object_array",
			target:     "secretsmanager.GetSecretValue",
			body:       []byte(`["not-an-object"]`),
			wantStatus: http.StatusBadRequest,
			wantCode:   "SerializationException",
		},
		{
			name:       "secretsmanager_oversized_body",
			target:     "secretsmanager.CreateSecret",
			body:       bytes.Repeat([]byte("a"), int(maxSecretsJSONBodyBytes)+1),
			wantStatus: http.StatusRequestEntityTooLarge,
			wantCode:   "RequestEntityTooLarge",
		},
		{
			name:       "ssm_malformed_json",
			target:     "AmazonSSM.PutParameter",
			body:       []byte(`{bad`),
			wantStatus: http.StatusBadRequest,
			wantCode:   "SerializationException",
		},
		{
			name:       "kms_malformed_json",
			target:     "TrentService.Encrypt",
			body:       []byte(`{bad`),
			wantStatus: http.StatusBadRequest,
			wantCode:   "SerializationException",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/x-amz-json-1.1")
			req.Header.Set("X-Amz-Target", tc.target)
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)

			if rr.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d (body=%s)", rr.Code, tc.wantStatus, rr.Body.String())
			}
			if !strings.Contains(rr.Body.String(), tc.wantCode) {
				t.Fatalf("body %q missing expected error code %q", rr.Body.String(), tc.wantCode)
			}
			if rr.Header().Get(errmap.HeaderBridgeErrorOrigin) == "" {
				t.Fatalf("missing %s header on >= 400 error response", errmap.HeaderBridgeErrorOrigin)
			}
		})
	}
}

package bridgecore

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func TestWriteWireErrorSanitizesCBORAndDefaultBranches(t *testing.T) {
	errCases := []struct {
		name string
		err  error
	}{
		{
			name: "grpc_goroutine_leak",
			err:  status.Error(codes.ResourceExhausted, "goroutine 42 [running]:\nruntime/debug.Stack()\nsecret-leak"),
		},
		{
			name: "grpc_embedded_rpc_prefix",
			err:  status.Error(codes.Unavailable, "rpc error: code = Unavailable desc = backend node down"),
		},
		{
			name: "deadline_with_goroutine",
			err:  status.Error(codes.DeadlineExceeded, "backend timeout goroutine 9 [running]"),
		},
		{
			name: "plain_error_with_rpc_and_goroutine",
			err:  errors.New("rpc error: code = Internal desc = hidden goroutine 7 [running]:\nstack"),
		},
	}

	cborProtocols := []struct {
		name  string
		proto protocol.Protocol
		mode  protocol.CBORMode
		svc   string
	}{
		{"rpc_v2_cbor_dynamodb", protocol.ProtocolSmithyRPCv2CBOR, protocol.CBORModeSmithyRPCv2, "dynamodb"},
		{"aws_cbor_1_1_events", protocol.ProtocolAWSCBOR11, protocol.CBORModeAWS11, "events"},
	}

	for _, cp := range cborProtocols {
		for _, tc := range errCases {
			t.Run(cp.name+"/"+tc.name, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodPost, "/", nil)
				rr := httptest.NewRecorder()
				cls := protocol.Classification{
					Protocol: cp.proto,
					Service:  cp.svc,
				}
				if err := WriteWireError(rr, req, cls, tc.err); err != nil {
					t.Fatalf("WriteWireError: %v", err)
				}
				var decoded map[string]any
				if err := protocol.UnmarshalCBOR(cp.mode, rr.Body.Bytes(), &decoded); err != nil {
					t.Fatalf("UnmarshalCBOR: %v", err)
				}
				msg, _ := decoded["message"].(string)
				if strings.Contains(msg, "goroutine ") {
					t.Fatalf("CBOR message leaked goroutine stack: %q", msg)
				}
				if strings.Contains(msg, "rpc error: code =") {
					t.Fatalf("CBOR message leaked raw grpc prefix: %q", msg)
				}
				if msg == "" {
					t.Fatalf("expected non-empty sanitized CBOR message, got %+v", decoded)
				}
			})
		}
	}

	for _, tc := range errCases {
		t.Run("default_branch/"+tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/", nil)
			rr := httptest.NewRecorder()
			cls := protocol.Classification{
				Protocol: protocol.ProtocolUnknown,
				Service:  "unknown",
			}
			if err := WriteWireError(rr, req, cls, tc.err); err != nil {
				t.Fatalf("WriteWireError default: %v", err)
			}
			var decoded map[string]any
			if err := json.Unmarshal(rr.Body.Bytes(), &decoded); err != nil {
				t.Fatalf("json.Unmarshal: %v", err)
			}
			msg, _ := decoded["message"].(string)
			if strings.Contains(msg, "goroutine ") {
				t.Fatalf("default branch leaked goroutine stack: %q", msg)
			}
			if strings.Contains(msg, "rpc error: code =") {
				t.Fatalf("default branch leaked raw grpc prefix: %q", msg)
			}
			if msg == "" {
				t.Fatalf("expected non-empty sanitized default message, got %+v", decoded)
			}
		})
	}
}

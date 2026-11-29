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

	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/auth"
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

func TestPipelineSkipAuthFuncScopedAndFailClosed(t *testing.T) {
	p, err := NewPipeline(t.Context(), PipelineOptions{
		Config: Config{
			BridgeName: "test-eventgrid",
			AuthMode:   auth.AuthModeFederatedPrincipal,
			ListenAddr: "127.0.0.1:8086",
		},
		SkipAuthFunc: func(r *http.Request, _ protocol.Classification) bool {
			return (r.Method == http.MethodPost || r.Method == http.MethodOptions) &&
				r.URL != nil && r.URL.Path == "/_shim/webhook" &&
				r.Header.Get("Authorization") == ""
		},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"validationResponse":"ok"}`))
		}),
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	defer func() { _ = p.Telemetry.Shutdown(t.Context()) }()

	// 1. Unauthenticated /_shim/webhook passes via SkipAuthFunc.
	reqWH := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/_shim/webhook", strings.NewReader("[]"))
	reqWH.Header.Set("aeg-event-type", "SubscriptionValidation")
	rrWH := httptest.NewRecorder()
	p.ServeHTTP(rrWH, reqWH)
	if rrWH.Code != http.StatusOK {
		t.Fatalf("POST /_shim/webhook status = %d, want 200 (body=%s)", rrWH.Code, rrWH.Body.String())
	}

	// 2. Unauthenticated Event Grid data-plane route MUST fail closed with 401 AzureFlavorJSON (NOT XML).
	reqEG := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/topics/orders-topic/api/events?api-version=2018-01-01", strings.NewReader("[]"))
	reqEG.Header.Set("Content-Type", "application/json")
	rrEG := httptest.NewRecorder()
	p.ServeHTTP(rrEG, reqEG)
	if rrEG.Code != http.StatusUnauthorized {
		t.Fatalf("unauth EventGrid status = %d, want 401", rrEG.Code)
	}
	var egErr struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rrEG.Body.Bytes(), &egErr); err != nil {
		t.Fatalf("EventGrid 401 body is not JSON (%v): %s", err, rrEG.Body.String())
	}
	if egErr.Error.Code == "" {
		t.Fatalf("EventGrid 401 JSON missing error.code: %s", rrEG.Body.String())
	}
}

package bridgecore

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/observe"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/semantics"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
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

func TestPipelineKinesisCBORErrorCodesAndStreamingFlusher(t *testing.T) {
	// 1. Verify WriteWireError maps cpguard denial & gRPC NotFound to Kinesis __type codes in CBOR 1.1.
	g := cpguard.New(cpguard.Config{})
	_, cpErr := g.Evaluate(context.Background(), cpguard.EvalRequest{
		Operation: "DeleteStream",
		Class:     cpguard.ClassControlDestructive,
		Resource:  "e2e-stream",
	})
	clsKinesisCBOR := protocol.Classification{
		Protocol:  protocol.ProtocolAWSCBOR11,
		Service:   "kinesis",
		Operation: "DeleteStream",
	}

	rrCP := httptest.NewRecorder()
	reqCP := httptest.NewRequest(http.MethodPost, "/", nil)
	if err := WriteWireError(rrCP, reqCP, clsKinesisCBOR, cpErr); err != nil {
		t.Fatalf("WriteWireError(cpguard): %v", err)
	}
	if rrCP.Code != http.StatusBadRequest {
		t.Fatalf("cpguard CBOR status = %d, want 400", rrCP.Code)
	}
	var cpDecoded map[string]any
	if err := protocol.UnmarshalCBOR(protocol.CBORModeAWS11, rrCP.Body.Bytes(), &cpDecoded); err != nil {
		t.Fatalf("UnmarshalCBOR(cpguard): %v", err)
	}
	if cpDecoded["__type"] != "AccessDeniedException" {
		t.Fatalf("cpguard CBOR __type = %v, want AccessDeniedException", cpDecoded["__type"])
	}

	rrNF := httptest.NewRecorder()
	if err := WriteWireError(rrNF, reqCP, clsKinesisCBOR, status.Error(codes.NotFound, "stream missing")); err != nil {
		t.Fatalf("WriteWireError(NotFound): %v", err)
	}
	var nfDecoded map[string]any
	if err := protocol.UnmarshalCBOR(protocol.CBORModeAWS11, rrNF.Body.Bytes(), &nfDecoded); err != nil {
		t.Fatalf("UnmarshalCBOR(NotFound): %v", err)
	}
	if nfDecoded["__type"] != "ResourceNotFoundException" {
		t.Fatalf("NotFound CBOR __type = %v, want ResourceNotFoundException", nfDecoded["__type"])
	}

	// 2. Verify auth.WriteAuthError maps SignatureDoesNotMatch -> InvalidSignatureException in CBOR 1.1.
	rrAuth := httptest.NewRecorder()
	if err := auth.WriteAuthError(rrAuth, reqCP, clsKinesisCBOR, auth.ErrSignatureDoesNotMatch); err != nil {
		t.Fatalf("auth.WriteAuthError: %v", err)
	}
	var authDecoded map[string]any
	if err := protocol.UnmarshalCBOR(protocol.CBORModeAWS11, rrAuth.Body.Bytes(), &authDecoded); err != nil {
		t.Fatalf("UnmarshalCBOR(auth): %v", err)
	}
	if authDecoded["__type"] != "InvalidSignatureException" {
		t.Fatalf("auth CBOR __type = %v, want InvalidSignatureException", authDecoded["__type"])
	}

	// 3. Verify http.NewResponseController(w).Flush() incrementally streams chunks through Pipeline + otelhttp + statusCapturingWriter over HTTP/1.1 & h2c!
	chunkGate := make(chan struct{})
	p, err := NewPipeline(t.Context(), PipelineOptions{
		Config: Config{
			BridgeName: "test-kinesis-stream",
			AuthMode:   auth.AuthModeWorkloadPassthrough,
			ListenAddr: "127.0.0.1:0",
		},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", protocol.ContentTypeEventStream)
			w.WriteHeader(http.StatusOK)
			rc := http.NewResponseController(w)
			_, _ = w.Write([]byte("chunk1\n"))
			if err := rc.Flush(); err != nil {
				t.Errorf("first Flush failed: %v", err)
				return
			}
			select {
			case <-chunkGate:
			case <-r.Context().Done():
				return
			}
			_, _ = w.Write([]byte("chunk2\n"))
			if err := rc.Flush(); err != nil {
				t.Errorf("second Flush failed: %v", err)
			}
		}),
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	srv, err := NewServer(ServerOptions{Pipeline: p})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	go func() { _ = srv.Serve(ln) }()
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	verifyStream := func(name string, client *http.Client) {
		t.Helper()
		resp, err := client.Post("http://"+ln.Addr().String()+"/", protocol.ContentTypeAWSJSON11, strings.NewReader("{}"))
		if err != nil {
			t.Fatalf("%s POST: %v", name, err)
		}
		defer resp.Body.Close()
		reader := bufio.NewReader(resp.Body)
		line1, err := reader.ReadString('\n')
		if err != nil || line1 != "chunk1\n" {
			t.Fatalf("%s first flushed chunk = %q, err=%v", name, line1, err)
		}
		close(chunkGate)
		rest, err := io.ReadAll(reader)
		if err != nil || string(rest) != "chunk2\n" {
			t.Fatalf("%s second flushed chunk = %q, err=%v", name, string(rest), err)
		}
	}

	verifyStream("http1", &http.Client{Timeout: 5 * time.Second})

	// Reset gate and test h2c (HTTP/2 unencrypted) streaming flush as well.
	chunkGate = make(chan struct{})
	protos := new(http.Protocols)
	protos.SetUnencryptedHTTP2(true)
	h2cClient := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			Protocols: protos,
			TLSClientConfig: &tls.Config{
				InsecureSkipVerify: true, // unused for h2c
			},
		},
	}
	verifyStream("h2c", h2cClient)

	// Confirm errmap.DomainError unused import isn't triggered; check Code override preserved.
	rrOverride := httptest.NewRecorder()
	if err := WriteWireError(rrOverride, reqCP, clsKinesisCBOR, &errmap.DomainError{
		Kind:       errmap.KindInvalidArgument,
		Code:       "ExpiredIteratorException",
		HTTPStatus: http.StatusBadRequest,
		Message:    "expired",
	}); err != nil {
		t.Fatalf("WriteWireError(override): %v", err)
	}
	var ovDecoded map[string]any
	if err := protocol.UnmarshalCBOR(protocol.CBORModeAWS11, rrOverride.Body.Bytes(), &ovDecoded); err != nil {
		t.Fatalf("UnmarshalCBOR(override): %v", err)
	}
	if ovDecoded["__type"] != "ExpiredIteratorException" {
		t.Fatalf("override CBOR __type = %v, want ExpiredIteratorException", ovDecoded["__type"])
	}
}

func TestHasCloudProtocolHeadersRecognizesAPIKeyAndAzureOpenAIErrorsJSON(t *testing.T) {
	reqMetrics := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8092/metrics", nil)
	reqMetrics.Header.Set("api-key", "some-secret")
	if !hasCloudProtocolHeaders(reqMetrics) {
		t.Fatalf("hasCloudProtocolHeaders should return true when api-key header is present")
	}

	// Unauthenticated Azure OpenAI request through Pipeline MUST return JSON 401, not Storage XML.
	p, err := NewPipeline(t.Context(), PipelineOptions{
		Config: Config{
			BridgeName: "test-genai",
			AuthMode:   auth.AuthModeFederatedPrincipal,
			ListenAddr: "127.0.0.1:8092",
		},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}),
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	defer func() { _ = p.Telemetry.Shutdown(t.Context()) }()

	reqAOAI := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8092/openai/deployments/gpt-4o/chat/completions?api-version=2024-10-21", strings.NewReader(`{}`))
	rr := httptest.NewRecorder()
	p.ServeHTTP(rr, reqAOAI)
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("unauth AOAI status = %d, want 401 (body=%s)", rr.Code, rr.Body.String())
	}
	if strings.Contains(rr.Body.String(), "<Error>") {
		t.Fatalf("AOAI error leaked XML: %s", rr.Body.String())
	}
}

func TestWriteWireErrorStepFunctionsAndLogicApps(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/", nil)
	clsSFN := protocol.Classification{
		Protocol:  protocol.ProtocolAWSJSON10,
		Service:   "states",
		Operation: "StartExecution",
	}
	rr := httptest.NewRecorder()
	if err := WriteWireError(rr, req, clsSFN, &errmap.DomainError{
		Kind:    errmap.KindAlreadyExists,
		Message: "duplicate execution",
	}); err != nil {
		t.Fatalf("WriteWireError(SFN): %v", err)
	}
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("SFN status = %d, want 400", rr.Code)
	}
	if ct := rr.Header().Get("Content-Type"); ct != protocol.ContentTypeAWSJSON10 {
		t.Fatalf("SFN Content-Type = %q, want %q", ct, protocol.ContentTypeAWSJSON10)
	}
	var sfnBody map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &sfnBody); err != nil {
		t.Fatalf("unmarshal SFN body: %v", err)
	}
	if sfnBody["__type"] != "com.amazonaws.swf.service.v2.model#ExecutionAlreadyExists" {
		t.Fatalf("SFN __type = %v", sfnBody["__type"])
	}

	// Azure Logic Apps error must emit JSON (not Storage XML).
	clsLA := protocol.Classification{
		Protocol:     protocol.ProtocolAzureREST,
		Service:      "azure-logicapps",
		AzureSurface: "logicapps",
	}
	rrLA := httptest.NewRecorder()
	if err := WriteWireError(rrLA, req, clsLA, &errmap.DomainError{
		Kind:       errmap.KindInvalidArgument,
		HTTPStatus: http.StatusBadRequest,
		Message:    "invalid trigger payload",
	}); err != nil {
		t.Fatalf("WriteWireError(LogicApps): %v", err)
	}
	if rrLA.Code != http.StatusBadRequest || strings.Contains(rrLA.Body.String(), "<Error>") {
		t.Fatalf("LogicApps error status=%d body=%s", rrLA.Code, rrLA.Body.String())
	}
}

func TestCognitoPipelineCPGuardAuthAndEntraFramingBypass(t *testing.T) {
	// 1. Cognito cpguard denial emits HTTP 400 + X-Bridge-Error-Origin: bridge-cpguard + AWS JSON 1.1 AccessDeniedException.
	p, err := NewPipeline(t.Context(), PipelineOptions{
		Config: Config{
			BridgeName: "identity-cognito-entra",
			AuthMode:   auth.AuthModeFederatedPrincipal,
			ListenAddr: "127.0.0.1:8094",
		},
		SkipAuthFunc: func(r *http.Request, cls protocol.Classification) bool {
			return cls.AzureSurface == "entra" && strings.HasPrefix(strings.ToLower(r.URL.Path), "/.well-known/")
		},
		OperationClassifier: func(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
			if cls.Operation == "CreateUserPool" {
				return cpguard.EvalRequest{
					Operation: "CreateUserPool",
					Class:     cpguard.ClassControlWrite,
					Resource:  "pool1",
				}, true
			}
			return cpguard.EvalRequest{Operation: cls.Operation, Class: cpguard.ClassData}, true
		},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"issuer":"http://127.0.0.1:8094"}`))
		}),
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	defer func() { _ = p.Telemetry.Shutdown(t.Context()) }()

	// Unauthenticated AdminGetUser -> 400 NotAuthorizedException in application/x-amz-json-1.1.
	reqAdmin := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8094/", strings.NewReader(`{"UserPoolId":"p1","Username":"alice"}`))
	reqAdmin.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
	reqAdmin.Header.Set("X-Amz-Target", "AWSCognitoIdentityProviderService.AdminGetUser")
	rrAdmin := httptest.NewRecorder()
	p.ServeHTTP(rrAdmin, reqAdmin)
	if rrAdmin.Code != http.StatusBadRequest {
		t.Fatalf("unauth AdminGetUser status = %d, want 400 (body=%s)", rrAdmin.Code, rrAdmin.Body.String())
	}
	if ct := rrAdmin.Header().Get("Content-Type"); ct != protocol.ContentTypeAWSJSON11 {
		t.Fatalf("unauth AdminGetUser Content-Type = %q, want %q", ct, protocol.ContentTypeAWSJSON11)
	}
	var adminErr map[string]any
	if err := json.Unmarshal(rrAdmin.Body.Bytes(), &adminErr); err != nil {
		t.Fatalf("unmarshal AdminGetUser err: %v", err)
	}
	if adminErr["__type"] != "NotAuthorizedException" {
		t.Fatalf("unauth AdminGetUser __type = %v, want NotAuthorizedException", adminErr["__type"])
	}

	// cpguard CreateUserPool denial (tested directly via WriteWireError and through Pipeline in PASSTHROUGH).
	pPT, err := NewPipeline(t.Context(), PipelineOptions{
		Config: Config{
			BridgeName: "identity-cognito-entra",
			AuthMode:   auth.AuthModeWorkloadPassthrough,
			ListenAddr: "127.0.0.1:8094",
		},
		OperationClassifier: func(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
			if cls.Operation == "CreateUserPool" {
				return cpguard.EvalRequest{
					Operation: "CreateUserPool",
					Class:     cpguard.ClassControlWrite,
					Resource:  "pool1",
				}, true
			}
			return cpguard.EvalRequest{Operation: cls.Operation, Class: cpguard.ClassData}, true
		},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}),
	})
	if err != nil {
		t.Fatalf("NewPipeline(PT): %v", err)
	}
	defer func() { _ = pPT.Telemetry.Shutdown(t.Context()) }()

	reqCP := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8094/", strings.NewReader(`{"PoolName":"p1"}`))
	reqCP.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
	reqCP.Header.Set("X-Amz-Target", "AWSCognitoIdentityProviderService.CreateUserPool")
	rrCP := httptest.NewRecorder()
	pPT.ServeHTTP(rrCP, reqCP)
	if rrCP.Code != http.StatusBadRequest {
		t.Fatalf("cpguard CreateUserPool status = %d, want 400 (body=%s)", rrCP.Code, rrCP.Body.String())
	}
	if origin := rrCP.Header().Get("X-Bridge-Error-Origin"); origin != "bridge-cpguard" {
		t.Fatalf("X-Bridge-Error-Origin = %q, want bridge-cpguard", origin)
	}
	if ct := rrCP.Header().Get("Content-Type"); ct != protocol.ContentTypeAWSJSON11 {
		t.Fatalf("CreateUserPool Content-Type = %q, want %q", ct, protocol.ContentTypeAWSJSON11)
	}
	var cpBody map[string]any
	if err := json.Unmarshal(rrCP.Body.Bytes(), &cpBody); err != nil {
		t.Fatalf("unmarshal cpguard body: %v", err)
	}
	if cpBody["__type"] != "AccessDeniedException" {
		t.Fatalf("cpguard __type = %v, want AccessDeniedException", cpBody["__type"])
	}

	// 2. Entra OIDC with ?api-version=1.0 must NOT have storage X-Ms-Version / X-Ms-Request-Id stamped by azureFramingWriter.
	reqDisc := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8094/.well-known/openid-configuration?api-version=1.0", nil)
	rrDisc := httptest.NewRecorder()
	p.ServeHTTP(rrDisc, reqDisc)
	if rrDisc.Code != http.StatusOK {
		t.Fatalf("Entra discovery status = %d, want 200", rrDisc.Code)
	}
	if v := rrDisc.Header().Get("X-Ms-Version"); v != "" {
		t.Fatalf("azureFramingWriter unexpectedly stamped X-Ms-Version=%q onto Entra OIDC response", v)
	}
	if id := rrDisc.Header().Get("X-Ms-Request-Id"); id != "" {
		t.Fatalf("azureFramingWriter unexpectedly stamped X-Ms-Request-Id=%q onto Entra OIDC response", id)
	}

	// 3. Unauthenticated Graph /v1.0/users under FEDERATED_PRINCIPAL returns JSON 401 (never Storage XML).
	reqGraph := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8094/v1.0/users", nil)
	rrGraph := httptest.NewRecorder()
	p.ServeHTTP(rrGraph, reqGraph)
	if rrGraph.Code != http.StatusUnauthorized {
		t.Fatalf("unauth Graph status = %d, want 401 (body=%s)", rrGraph.Code, rrGraph.Body.String())
	}
	if strings.Contains(rrGraph.Body.String(), "<Error>") {
		t.Fatalf("Graph 401 leaked Storage XML: %s", rrGraph.Body.String())
	}
}

func TestConfigM7BFieldsAndValidation(t *testing.T) {
	env := map[string]string{
		EnvBridgeName:                 "aws-dynamodb",
		EnvShutdownDrainDelay:         "5s",
		EnvShutdownTimeout:            "25s",
		EnvSuppressDiagnosticHeaders:  "true",
		semantics.EnvSemanticMode:     "strict",
		semantics.EnvMaxLeaseDuration: "6h",
		observe.EnvObserveMode:        "passive",
		observe.EnvObserveSampleRate:  "0.2",
	}
	cfg, err := ConfigFromLookup(func(k string) (string, bool) { v, ok := env[k]; return v, ok })
	if err != nil {
		t.Fatalf("ConfigFromLookup: %v", err)
	}
	if cfg.ShutdownDrainDelay != 5*time.Second || cfg.ShutdownTimeout != 25*time.Second || !cfg.SuppressDiagnosticHeaders {
		t.Fatalf("unexpected drain/suppress config: %+v", cfg)
	}
	if cfg.Semantics.MaxLeaseDuration != 6*time.Hour || cfg.Observe.Mode != observe.ModePassive || cfg.Observe.SampleRate != 0.2 {
		t.Fatalf("unexpected semantics/observe config: %+v", cfg)
	}

	// ShutdownDrainDelay >= ShutdownTimeout must fail validation.
	badEnv := map[string]string{
		EnvShutdownDrainDelay: "30s",
		EnvShutdownTimeout:    "25s",
	}
	if _, err := ConfigFromLookup(func(k string) (string, bool) { v, ok := badEnv[k]; return v, ok }); err == nil {
		t.Fatalf("expected error when ShutdownDrainDelay >= ShutdownTimeout")
	}
}

func TestWriteWireErrorPropagatesExtraHeadersAndOriginOnCBORAndDefault(t *testing.T) {
	de := &errmap.DomainError{
		Kind:       errmap.KindInvalidArgument,
		Origin:     errmap.OriginBridgeSemanticStrict,
		Code:       "ValidationException",
		HTTPStatus: http.StatusBadRequest,
		Message:    "strict guard rejected",
		ExtraHeaders: map[string]string{
			"X-Custom-Extra": "preserved",
		},
	}

	for _, proto := range []protocol.Protocol{protocol.ProtocolSmithyRPCv2CBOR, protocol.ProtocolAWSCBOR11, protocol.ProtocolUnknown} {
		rr := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/", nil)
		cls := protocol.Classification{Protocol: proto, Service: "dynamodb"}
		if err := WriteWireError(rr, req, cls, de); err != nil {
			t.Fatalf("WriteWireError(%s): %v", proto, err)
		}
		if got := rr.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginBridgeSemanticStrict) {
			t.Errorf("%s %s = %q, want %q", proto, errmap.HeaderBridgeErrorOrigin, got, errmap.OriginBridgeSemanticStrict)
		}
		if got := rr.Header().Get("X-Custom-Extra"); got != "preserved" {
			t.Errorf("%s X-Custom-Extra = %q, want preserved", proto, got)
		}
	}
}

type threadSafeBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *threadSafeBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *threadSafeBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestPipelineErrorOriginSuppressionMetricsLogsObserveAndSTS(t *testing.T) {
	// 1. SuppressDiagnosticHeaders=true omits X-Bridge-Error-Origin on wire while keeping metric + slog.Warn + dynamoFramingWriter preservation.
	var logBuf threadSafeBuf
	tel, err := telemetry.Init(t.Context(), telemetry.Config{
		ServiceName: "aws-dynamodb",
		BridgeName:  "aws-dynamodb",
		LogLevel:    slog.LevelInfo,
		LogWriter:   &logBuf,
	})
	if err != nil {
		t.Fatalf("telemetry.Init: %v", err)
	}
	defer func() { _ = tel.Shutdown(t.Context()) }()

	var obsBuf threadSafeBuf
	rec, err := observe.NewRecorderWithWriter(observe.Config{
		Mode:          observe.ModePassive,
		FlushInterval: time.Hour,
	}, "aws-dynamodb", &obsBuf)
	if err != nil {
		t.Fatalf("observe.NewRecorderWithWriter: %v", err)
	}

	ev, err := semantics.NewEvaluator(semantics.DefaultConfig(), "aws-dynamodb", tel.Metrics, tel.Logger)
	if err != nil {
		t.Fatalf("semantics.NewEvaluator: %v", err)
	}

	pSuppressed, err := NewPipeline(t.Context(), PipelineOptions{
		Config: Config{
			BridgeName:                "aws-dynamodb",
			AuthMode:                  auth.AuthModeWorkloadPassthrough,
			ListenAddr:                "127.0.0.1:0",
			SuppressDiagnosticHeaders: true,
		},
		Telemetry: tel,
		Observer:  rec,
		ErrorHandler: func(w http.ResponseWriter, r *http.Request) error {
			// Read body to prove peekAndRestoreBody preserved request payload.
			raw, _ := io.ReadAll(r.Body)
			if !strings.Contains(string(raw), "FilterExpression") {
				return errors.New("body missing after peek")
			}
			return ev.Check(r.Context(), semantics.GuardDDBGSIConsistentRead, "Query", "gsi consistent read rejected", nil)
		},
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"TableName":"Orders","FilterExpression":"customer_id = :c"}`))
	req.Header.Set("Content-Type", protocol.ContentTypeAWSJSON10)
	req.Header.Set("X-Amz-Target", "DynamoDB_20120810.Query")
	rr := httptest.NewRecorder()
	pSuppressed.ServeHTTP(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 (body=%s)", rr.Code, rr.Body.String())
	}
	if got := rr.Header().Get(errmap.HeaderBridgeErrorOrigin); got != "" {
		t.Fatalf("expected X-Bridge-Error-Origin suppressed on wire, got %q", got)
	}

	// Verify metric and structured log recorded bridge-semantic-strict + graduation ops.
	metricsRec := httptest.NewRecorder()
	tel.Metrics.Handler().ServeHTTP(metricsRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	mBody := metricsRec.Body.String()
	if !strings.Contains(mBody, `gcp_bridge_error_origins_total{bridge="aws-dynamodb",origin="bridge-semantic-strict",source_op="dynamodb.Query",status_code="400"} 1`) {
		t.Errorf("missing error origin metric in:\n%s", mBody)
	}
	if !strings.Contains(mBody, `gcp_bridge_graduation_ops_total{bridge="aws-dynamodb",complexity_class="moderate_query_or_batch",source_op="dynamodb.Query"} 1`) {
		t.Errorf("missing graduation ops metric in:\n%s", mBody)
	}
	if !strings.Contains(logBuf.String(), `"errorOrigin":"bridge-semantic-strict"`) {
		t.Errorf("missing errorOrigin structured log in: %s", logBuf.String())
	}

	// Flush observe and verify passive summary captured semantic_guard without leaking PII.
	if err := rec.Close(t.Context()); err != nil {
		t.Fatalf("rec.Close: %v", err)
	}
	obsOut := obsBuf.String()
	if !strings.Contains(obsOut, `"semanticGuard":"ddb.gsi_consistent_read"`) || strings.Contains(obsOut, "Orders") || strings.Contains(obsOut, "customer_id") {
		t.Fatalf("unexpected observe output: %s", obsOut)
	}

	// 2. Non-suppressed pipeline + dynamoFramingWriter preserves X-Bridge-Error-Origin + auth & STS broker origins.
	sealer, err := auth.NewSoftwareAEADSealer("", nil)
	if err != nil {
		t.Fatalf("NewSoftwareAEADSealer: %v", err)
	}
	stsBroker, err := auth.NewSTSBroker(auth.STSBrokerConfig{
		Mode:   auth.AuthModeWorkloadPassthrough,
		Sealer: sealer,
	})
	if err != nil {
		t.Fatalf("NewSTSBroker: %v", err)
	}

	pNormal, err := NewPipeline(t.Context(), PipelineOptions{
		Config: Config{
			BridgeName: "aws-dynamodb",
			AuthMode:   auth.AuthModeWorkloadPassthrough,
			ListenAddr: "127.0.0.1:0",
		},
		STSBroker: stsBroker,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set(errmap.HeaderBridgeErrorOrigin, string(errmap.OriginBridgeValidation))
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"__type":"ValidationException","message":"bad"}`))
		}),
	})
	if err != nil {
		t.Fatalf("NewPipeline(normal): %v", err)
	}
	defer func() { _ = pNormal.Telemetry.Shutdown(t.Context()) }()

	// Direct Handler error through dynamoFramingWriter preserves X-Bridge-Error-Origin.
	ddbReq := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{}`))
	ddbReq.Header.Set("Content-Type", protocol.ContentTypeAWSJSON10)
	ddbReq.Header.Set("X-Amz-Target", "DynamoDB_20120810.GetItem")
	ddbRR := httptest.NewRecorder()
	pNormal.ServeHTTP(ddbRR, ddbReq)
	if got := ddbRR.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginBridgeValidation) {
		t.Fatalf("dynamoFramingWriter stripped/missed X-Bridge-Error-Origin: got %q", got)
	}
	if ddbRR.Header().Get("X-Amz-Crc32") == "" {
		t.Fatalf("dynamoFramingWriter missing X-Amz-Crc32")
	}

	// STS broker invalid action stamps bridge-validation.
	stsReq := httptest.NewRequest(http.MethodPost, "/?Action=UnknownAction&Version=2011-06-15", nil)
	stsRR := httptest.NewRecorder()
	pNormal.ServeHTTP(stsRR, stsReq)
	if stsRR.Code != http.StatusBadRequest {
		t.Fatalf("STS invalid action status = %d, want 400", stsRR.Code)
	}
	if got := stsRR.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginBridgeValidation) {
		t.Fatalf("STS error origin = %q, want %q", got, errmap.OriginBridgeValidation)
	}

	// protocol.Demuxer standalone error sets X-Bridge-Error-Origin.
	demux := protocol.NewDemuxer()
	demuxRR := httptest.NewRecorder()
	demux.ServeHTTP(demuxRR, httptest.NewRequest(http.MethodGet, "/plain", nil))
	if demuxRR.Code != http.StatusNotImplemented || demuxRR.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeUnsupported) {
		t.Fatalf("Demuxer fallback = (%d, origin=%q)", demuxRR.Code, demuxRR.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}

	// auth.HandleUserDelegationKey error sets X-Bridge-Error-Origin.
	udkRR := httptest.NewRecorder()
	auth.HandleUserDelegationKey(udkRR, httptest.NewRequest(http.MethodPost, "/?restype=service&comp=userdelegationkey", nil), nil, nil)
	if udkRR.Code != http.StatusInternalServerError || udkRR.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeInternal) {
		t.Fatalf("HandleUserDelegationKey(nil deriver) = (%d, origin=%q)", udkRR.Code, udkRR.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}
}

func TestPipelineLoopbackHintsAndStrictDefaults(t *testing.T) {
	// Default ConfigFromLookup(nil) preserves FEDERATED_PRINCIPAL and AUTO_PROVISION_DEV=false.
	cfg, err := ConfigFromLookup(nil)
	if err != nil {
		t.Fatalf("ConfigFromLookup(nil): %v", err)
	}
	if cfg.AuthMode != auth.AuthModeFederatedPrincipal || cfg.CPGuard.AutoProvisionDev {
		t.Fatalf("unexpected defaults: AuthMode=%q AutoProvisionDev=%v", cfg.AuthMode, cfg.CPGuard.AutoProvisionDev)
	}

	// Pipeline auth denial on loopback vs non-loopback RemoteAddr.
	pAuth, err := NewPipeline(t.Context(), PipelineOptions{
		Config: Config{
			BridgeName: "aws-dynamodb",
			AuthMode:   auth.AuthModeFederatedPrincipal,
			ListenAddr: "127.0.0.1:0",
		},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}),
	})
	if err != nil {
		t.Fatalf("NewPipeline(auth): %v", err)
	}
	defer func() { _ = pAuth.Telemetry.Shutdown(t.Context()) }()

	reqLoopAuth := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/", strings.NewReader(`{}`))
	reqLoopAuth.RemoteAddr = "127.0.0.1:51000"
	reqLoopAuth.Header.Set("Content-Type", protocol.ContentTypeAWSJSON10)
	reqLoopAuth.Header.Set("X-Amz-Target", "DynamoDB_20120810.ListTables")
	rrLoopAuth := httptest.NewRecorder()
	pAuth.ServeHTTP(rrLoopAuth, reqLoopAuth)
	if rrLoopAuth.Code != http.StatusBadRequest || rrLoopAuth.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeAuth) {
		t.Fatalf("loopback auth err = (%d, origin=%q)", rrLoopAuth.Code, rrLoopAuth.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}
	if !strings.Contains(rrLoopAuth.Body.String(), "AUTH_MODE=WORKLOAD_PASSTHROUGH") {
		t.Fatalf("pipeline auth loopback missing hint: %s", rrLoopAuth.Body.String())
	}

	reqRemoteAuth := httptest.NewRequest(http.MethodPost, "http://localhost:8081/", strings.NewReader(`{}`))
	reqRemoteAuth.RemoteAddr = "203.0.113.5:51000"
	reqRemoteAuth.Host = "localhost"
	reqRemoteAuth.Header.Set("Content-Type", protocol.ContentTypeAWSJSON10)
	reqRemoteAuth.Header.Set("X-Amz-Target", "DynamoDB_20120810.ListTables")
	rrRemoteAuth := httptest.NewRecorder()
	pAuth.ServeHTTP(rrRemoteAuth, reqRemoteAuth)
	if strings.Contains(rrRemoteAuth.Body.String(), "AUTH_MODE=WORKLOAD_PASSTHROUGH") {
		t.Fatalf("pipeline non-loopback leaked hint: %s", rrRemoteAuth.Body.String())
	}

	// Pipeline cpguard denial on loopback vs non-loopback X-Forwarded-For.
	pCP, err := NewPipeline(t.Context(), PipelineOptions{
		Config: Config{
			BridgeName: "aws-dynamodb",
			AuthMode:   auth.AuthModeWorkloadPassthrough,
			ListenAddr: "127.0.0.1:0",
		},
		OperationClassifier: func(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
			return cpguard.EvalRequest{Operation: "CreateTable", Class: cpguard.ClassControlWrite, Resource: "Orders"}, true
		},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}),
	})
	if err != nil {
		t.Fatalf("NewPipeline(cpguard): %v", err)
	}
	defer func() { _ = pCP.Telemetry.Shutdown(t.Context()) }()

	reqLoopCP := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/", strings.NewReader(`{"TableName":"Orders"}`))
	reqLoopCP.RemoteAddr = "127.0.0.1:52000"
	reqLoopCP.Header.Set("Content-Type", protocol.ContentTypeAWSJSON10)
	reqLoopCP.Header.Set("X-Amz-Target", "DynamoDB_20120810.CreateTable")
	rrLoopCP := httptest.NewRecorder()
	pCP.ServeHTTP(rrLoopCP, reqLoopCP)
	if rrLoopCP.Code != http.StatusBadRequest || rrLoopCP.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeCPGuard) {
		t.Fatalf("loopback cpguard err = (%d, origin=%q)", rrLoopCP.Code, rrLoopCP.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}
	if !strings.Contains(rrLoopCP.Body.String(), "AUTO_PROVISION_DEV=true") {
		t.Fatalf("pipeline cpguard loopback missing hint: %s", rrLoopCP.Body.String())
	}

	reqXFFCP := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8081/", strings.NewReader(`{"TableName":"Orders"}`))
	reqXFFCP.RemoteAddr = "127.0.0.1:52001"
	reqXFFCP.Header.Set("X-Forwarded-For", "198.51.100.7")
	reqXFFCP.Header.Set("Content-Type", protocol.ContentTypeAWSJSON10)
	reqXFFCP.Header.Set("X-Amz-Target", "DynamoDB_20120810.CreateTable")
	rrXFFCP := httptest.NewRecorder()
	pCP.ServeHTTP(rrXFFCP, reqXFFCP)
	if strings.Contains(rrXFFCP.Body.String(), "127.0.0.1 loopback dev") {
		t.Fatalf("pipeline cpguard with non-loopback XFF leaked hint: %s", rrXFFCP.Body.String())
	}

	// WriteWireError directly with OriginBridgeAuth DomainError on loopback.
	reqWire := httptest.NewRequest(http.MethodGet, "https://127.0.0.1:8082/dbs", nil)
	reqWire.RemoteAddr = "127.0.0.1:53000"
	rrWire := httptest.NewRecorder()
	err = WriteWireError(rrWire, reqWire, protocol.Classification{Protocol: protocol.ProtocolAzureREST, AzureSurface: "cosmos"}, &errmap.DomainError{
		Kind:         errmap.KindUnauthenticated,
		Origin:       errmap.OriginBridgeAuth,
		Code:         "Unauthorized",
		HTTPStatus:   http.StatusUnauthorized,
		Message:      "auth token required",
		ExtraHeaders: map[string]string{"X-Ms-Authentication-Error-Detail": "auth token required"},
	})
	if err != nil {
		t.Fatalf("WriteWireError(OriginBridgeAuth): %v", err)
	}
	if !strings.Contains(rrWire.Body.String(), "AUTH_MODE=WORKLOAD_PASSTHROUGH") {
		t.Fatalf("WriteWireError(OriginBridgeAuth) missing hint: %s", rrWire.Body.String())
	}
	if detail := rrWire.Header().Get("X-Ms-Authentication-Error-Detail"); !strings.Contains(detail, "AUTH_MODE=WORKLOAD_PASSTHROUGH") || strings.ContainsAny(detail, "\r\n") {
		t.Fatalf("X-Ms-Authentication-Error-Detail unexpected: %q", detail)
	}
}

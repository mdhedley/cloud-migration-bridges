package eventbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fxamacker/cbor/v2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

func newTestPipeline(t *testing.T, autoProvision bool, mockURL, sqsURL string, schemaMode codec.SchemaMode) (*bridgecore.Pipeline, *Backend) {
	t.Helper()
	buses, rules := DefaultE2ESeedTopology()
	cfg := Config{
		BridgeName:        "aws-eventbridge",
		ListenAddr:        "127.0.0.1:8085",
		GCPProjectID:      "test-proj",
		GCPRegion:         "us-central1",
		AWSRegion:         "us-east-1",
		AWSAccountID:      "000000000000",
		SchemaMode:        schemaMode,
		MaxPutEventsBytes: DefaultMaxPutEventsBytes,
		BackendMode:       "eventarc_advanced",
		DefaultMessageBus: "eb-default",
		SeedE2ETopology:   true,
		MockGCPEndpoint:   mockURL,
		SQSEndpoint:       sqsURL,
		SeedBuses:         buses,
		SeedRules:         rules,
	}
	b, err := NewBackend(cfg)
	if err != nil {
		t.Fatalf("NewBackend: %v", err)
	}
	h := NewHandler(b)

	tel, err := telemetry.Init(context.Background(), telemetry.Config{
		ServiceName: "aws-eventbridge",
		BridgeName:  "aws-eventbridge",
	})
	if err != nil {
		t.Fatalf("telemetry.Init: %v", err)
	}
	t.Cleanup(func() { _ = tel.Shutdown(context.Background()) })

	authenticator, err := auth.NewAuthenticator(auth.AuthenticatorConfig{
		Mode: auth.AuthModeWorkloadPassthrough,
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	bcCfg := bridgecore.Config{
		BridgeName: "aws-eventbridge",
		ListenAddr: "127.0.0.1:8085",
		AuthMode:   auth.AuthModeWorkloadPassthrough,
		SchemaMode: schemaMode,
		CPGuard:    cpguard.Config{AutoProvisionDev: autoProvision},
	}
	p, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
		Config:               bcCfg,
		Telemetry:            tel,
		Authenticator:        authenticator,
		OperationClassifier:  h.OperationClassifier,
		AuditTargetExtractor: h.AuditTargetExtractor,
		GCPBackendName:       "eventarc",
		DefaultProtocol:      protocol.ProtocolAWSJSON11,
		DefaultService:       "events",
		ErrorHandler:         h.HandleError,
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	return p, b
}

func doJSON11(t *testing.T, handler http.Handler, op string, body any) *httptest.ResponseRecorder {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(raw))
	req.RemoteAddr = "127.0.0.1:12345"
	req.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
	req.Header.Set("X-Amz-Target", "AWSEvents."+op)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func TestPutEventsJSON11And256KiBBoundary(t *testing.T) {
	var (
		mu       sync.Mutex
		captured []map[string]any
	)
	mockSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, ":publishEvents") {
			raw, _ := io.ReadAll(r.Body)
			var payload map[string]any
			_ = json.Unmarshal(raw, &payload)
			mu.Lock()
			captured = append(captured, map[string]any{
				"path":        r.URL.Path,
				"traceparent": r.Header.Get("traceparent"),
				"payload":     payload,
			})
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{}`))
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer mockSrv.Close()

	// Intentionally unreachable SQS endpoint to verify best-effort SQS target dispatch doesn't fail F20.
	p, _ := newTestPipeline(t, false, mockSrv.URL, "http://127.0.0.1:1", codec.SchemaModeBilingualNative)

	base := PutEventsEntry{
		Time:        &FlexTime{Time: time.Unix(1764266400, 0).UTC()},
		Source:      "com.acme.checkout",
		DetailType:  "Order Completed",
		Resources:   []string{"arn:aws:s3:::b"},
		TraceHeader: "Root=1-67475e20-12a4b8c9d0e1f2a3b4c5d6e7;Parent=53995c3f42cd8ad8;Sampled=1",
		Detail:      `{"p":""}`,
	}
	overhead := EntrySize(base)
	pad := DefaultMaxPutEventsBytes - overhead
	if pad <= 0 {
		t.Fatalf("unexpected overhead %d", overhead)
	}

	exactOK := map[string]any{
		"Entries": []map[string]any{{
			"Time":         1764266400,
			"Source":       base.Source,
			"DetailType":   base.DetailType,
			"Resources":    base.Resources,
			"TraceHeader":  base.TraceHeader,
			"Detail":       `{"p":"` + strings.Repeat("A", pad) + `"}`,
			"EventBusName": "default",
		}},
	}
	rec := doJSON11(t, p, "PutEvents", exactOK)
	if rec.Code != http.StatusOK {
		t.Fatalf("exact 262144B status = %d, body=%s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != protocol.ContentTypeAWSJSON11 {
		t.Fatalf("Content-Type = %q", ct)
	}
	if rec.Header().Get("X-Amzn-RequestId") == "" {
		t.Fatalf("missing X-Amzn-RequestId")
	}

	// Verify CloudEvents normalization & traceparent in captured mockgcp call.
	mu.Lock()
	if len(captured) != 1 {
		mu.Unlock()
		t.Fatalf("expected 1 mockgcp eventarc call, got %d", len(captured))
	}
	capCall := captured[0]
	mu.Unlock()
	if !strings.Contains(capCall["traceparent"].(string), "67475e2012a4b8c9d0e1f2a3b4c5d6e7") {
		t.Fatalf("missing W3C trace ID in traceparent: %v", capCall["traceparent"])
	}
	evList := capCall["payload"].(map[string]any)["events"].([]any)
	ev0 := evList[0].(map[string]any)
	ceType := ev0["type"].(string)
	if strings.ContainsAny(ceType, " \t\n") || !strings.Contains(ceType, "Order_Completed") {
		t.Fatalf("unexpected ce-type: %q", ceType)
	}
	attrs := ev0["attributes"].(map[string]any)
	if attrs["ebdetailtype"] != "Order Completed" {
		t.Fatalf("expected ebdetailtype preserved, got %v", attrs["ebdetailtype"])
	}

	// 262,145 bytes -> 400 ValidationException
	over := map[string]any{
		"Entries": []map[string]any{{
			"Time":        1764266400,
			"Source":      base.Source,
			"DetailType":  base.DetailType,
			"Resources":   base.Resources,
			"TraceHeader": base.TraceHeader,
			"Detail":      `{"p":"` + strings.Repeat("A", pad+1) + `"}`,
		}},
	}
	recOver := doJSON11(t, p, "PutEvents", over)
	if recOver.Code != http.StatusBadRequest {
		t.Fatalf("262145B status = %d, want 400", recOver.Code)
	}
	var errBody map[string]any
	_ = json.Unmarshal(recOver.Body.Bytes(), &errBody)
	if errBody["__type"] != "ValidationException" {
		t.Fatalf("262145B __type = %v, want ValidationException", errBody["__type"])
	}

	// 0 entries and 11 entries -> 400 ValidationException
	recZero := doJSON11(t, p, "PutEvents", map[string]any{"Entries": []any{}})
	if recZero.Code != http.StatusBadRequest {
		t.Fatalf("0 entries status = %d, want 400", recZero.Code)
	}
	_ = json.Unmarshal(recZero.Body.Bytes(), &errBody)
	if errBody["__type"] != "ValidationException" {
		t.Fatalf("0 entries __type = %v, want ValidationException", errBody["__type"])
	}

	eleven := make([]map[string]any, 11)
	for i := range eleven {
		eleven[i] = map[string]any{"Source": "s", "DetailType": "t", "Detail": `{"i":1}`}
	}
	recEleven := doJSON11(t, p, "PutEvents", map[string]any{"Entries": eleven})
	if recEleven.Code != http.StatusBadRequest {
		t.Fatalf("11 entries status = %d, want 400", recEleven.Code)
	}
}

func TestPutEventsPartialFailureAndCBOR(t *testing.T) {
	p, _ := newTestPipeline(t, false, "", "", codec.SchemaModeBilingualNative)

	rec := doJSON11(t, p, "PutEvents", map[string]any{
		"Entries": []map[string]any{
			{"Source": "com.acme.ok", "DetailType": "Good", "Detail": `{"ok":true}`},
			{"Source": "com.acme.bad", "DetailType": "Bad", "Detail": "NOT_JSON_OBJECT"},
			{"DetailType": "MissingSource", "Detail": `{"x":1}`},
		},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("partial batch status = %d, body=%s", rec.Code, rec.Body.String())
	}
	var out PutEventsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if out.FailedEntryCount != 2 || len(out.Entries) != 3 {
		t.Fatalf("unexpected response: %+v", out)
	}
	if out.Entries[0].EventId == "" || out.Entries[0].ErrorCode != "" {
		t.Fatalf("entry 0 should succeed: %+v", out.Entries[0])
	}
	if out.Entries[1].ErrorCode != "MalformedDetail" {
		t.Fatalf("entry 1 ErrorCode = %q, want MalformedDetail", out.Entries[1].ErrorCode)
	}
	if out.Entries[2].ErrorCode != "InvalidArgument" {
		t.Fatalf("entry 2 ErrorCode = %q, want InvalidArgument", out.Entries[2].ErrorCode)
	}

	// Smithy rpc-v2-cbor PutEvents with CBOR Tag 1 epoch seconds
	cborReqBody, err := protocol.MarshalCBOR(protocol.CBORModeSmithyRPCv2, map[string]any{
		"Entries": []map[string]any{{
			"Source":     "com.acme.cbor",
			"DetailType": "CborEvent",
			"Detail":     `{"ok":true}`,
			"Time":       cbor.Tag{Number: 1, Content: int64(1764266400)},
		}},
	})
	if err != nil {
		t.Fatalf("MarshalCBOR: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/service/AWSEvents/operation/PutEvents", bytes.NewReader(cborReqBody))
	req.RemoteAddr = "127.0.0.1:12345"
	req.Header.Set("Content-Type", protocol.ContentTypeCBOR)
	req.Header.Set("Accept", protocol.ContentTypeCBOR)
	req.Header.Set("smithy-protocol", protocol.SmithyProtocolRPCv2CBOR)
	cborRec := httptest.NewRecorder()
	p.ServeHTTP(cborRec, req)
	if cborRec.Code != http.StatusOK {
		t.Fatalf("CBOR PutEvents status = %d, body=%s", cborRec.Code, cborRec.Body.String())
	}
	if cborRec.Header().Get("Content-Type") != protocol.ContentTypeCBOR {
		t.Fatalf("CBOR Content-Type = %q", cborRec.Header().Get("Content-Type"))
	}
	if cborRec.Header().Get("Smithy-Protocol") != protocol.SmithyProtocolRPCv2CBOR {
		t.Fatalf("Smithy-Protocol = %q", cborRec.Header().Get("Smithy-Protocol"))
	}
	var cborOut PutEventsResponse
	if err := protocol.UnmarshalCBOR(protocol.CBORModeSmithyRPCv2, cborRec.Body.Bytes(), &cborOut); err != nil {
		t.Fatalf("UnmarshalCBOR response: %v", err)
	}
	if cborOut.FailedEntryCount != 0 || len(cborOut.Entries) != 1 || cborOut.Entries[0].EventId == "" {
		t.Fatalf("unexpected CBOR response: %+v", cborOut)
	}
}

func TestTestEventPatternAndCEL(t *testing.T) {
	p, _ := newTestPipeline(t, false, "", "", codec.SchemaModeBilingualNative)

	cases := []struct {
		name    string
		pattern string
		pos     string
		neg     string
	}{
		{
			name:    "numeric",
			pattern: `{"detail":{"amount":[{"numeric":[">=",100,"<",5000]}]}}`,
			pos:     `{"source":"s","detail-type":"t","detail":{"amount":250}}`,
			neg:     `{"source":"s","detail-type":"t","detail":{"amount":5000}}`,
		},
		{
			name:    "prefix_suffix_ignore_case",
			pattern: `{"detail":{"sku":[{"prefix":"PRO-"}],"tag":[{"suffix":"-XL"}],"country":[{"equals-ignore-case":"us"}]}}`,
			pos:     `{"source":"s","detail-type":"t","detail":{"sku":"PRO-1","tag":"A-XL","country":"US"}}`,
			neg:     `{"source":"s","detail-type":"t","detail":{"sku":"STD-1","tag":"A-XL","country":"US"}}`,
		},
		{
			name:    "anything_but_exists_wildcard_cidr_or",
			pattern: `{"$or":[{"detail":{"env":[{"anything-but":["dev","test"]}],"coupon":[{"exists":false}],"path":[{"wildcard":"/api/*/v1"}],"ip":[{"cidr":"10.0.0.0/8"}]}},{"detail":{"vip":[true]}}]}`,
			pos:     `{"source":"s","detail-type":"t","detail":{"env":"prod","path":"/api/orders/v1","ip":"10.1.2.3"}}`,
			neg:     `{"source":"s","detail-type":"t","detail":{"env":"dev","path":"/api/orders/v1","ip":"10.1.2.3","vip":false}}`,
		},
		{
			name:    "utf8_kelvin_prefix_suffix_ignore_case",
			pattern: `{"detail":{"pfx":[{"prefix":{"equals-ignore-case":"K"}}],"sfx":[{"suffix":{"equals-ignore-case":"K"}}]}}`,
			pos:     `{"source":"s","detail-type":"t","detail":{"pfx":"k12","sfx":"12k"}}`,
			neg:     `{"source":"s","detail-type":"t","detail":{"pfx":"m12","sfx":"12k"}}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			recPos := doJSON11(t, p, "TestEventPattern", map[string]any{"EventPattern": tc.pattern, "Event": tc.pos})
			if recPos.Code != http.StatusOK {
				t.Fatalf("pos status=%d body=%s", recPos.Code, recPos.Body.String())
			}
			var outPos TestEventPatternResponse
			_ = json.Unmarshal(recPos.Body.Bytes(), &outPos)
			if !outPos.Result {
				t.Fatalf("expected positive match for %s", tc.name)
			}

			recNeg := doJSON11(t, p, "TestEventPattern", map[string]any{"EventPattern": tc.pattern, "Event": tc.neg})
			if recNeg.Code != http.StatusOK {
				t.Fatalf("neg status=%d body=%s", recNeg.Code, recNeg.Body.String())
			}
			var outNeg TestEventPatternResponse
			_ = json.Unmarshal(recNeg.Body.Bytes(), &outNeg)
			if outNeg.Result {
				t.Fatalf("expected negative match for %s", tc.name)
			}

			if cel, err := EventPatternToCEL(tc.pattern); err != nil || cel == "" {
				t.Fatalf("EventPatternToCEL failed: %v", err)
			}
		})
	}

	// Invalid patterns must return 400 InvalidEventPatternException
	for _, bad := range []string{`{bad`, `{"detail":{"x":[{"bogus-op":1}]}}`, `{"detail":{"x":[{"numeric":["==","notnum"]}]}}`} {
		rec := doJSON11(t, p, "TestEventPattern", map[string]any{
			"EventPattern": bad,
			"Event":        `{"source":"s","detail-type":"t","detail":{"x":1}}`,
		})
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("bad pattern %q status=%d, want 400", bad, rec.Code)
		}
		var errDoc map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &errDoc)
		if errDoc["__type"] != "InvalidEventPatternException" {
			t.Fatalf("bad pattern %q __type=%v, want InvalidEventPatternException", bad, errDoc["__type"])
		}
		if strings.Contains(rec.Body.String(), "goroutine ") || strings.Contains(rec.Body.String(), "rpc error:") {
			t.Fatalf("internal leak in error response: %s", rec.Body.String())
		}
	}
}

func TestControlPlaneMissingBusAndSQSTargetDispatch(t *testing.T) {
	var (
		mu      sync.Mutex
		sqsMsgs []string
	)
	sqsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		mu.Lock()
		sqsMsgs = append(sqsMsgs, string(raw))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		_, _ = w.Write([]byte(`{"MessageId":"sqs-1"}`))
	}))
	defer sqsSrv.Close()

	p, _ := newTestPipeline(t, false, "", sqsSrv.URL, codec.SchemaModeStrictEnvelope)

	// Missing bus -> 400 ResourceNotFoundException
	for _, tc := range []struct {
		op   string
		body map[string]any
	}{
		{"DescribeEventBus", map[string]any{"Name": "no-such-bus"}},
		{"ListRules", map[string]any{"EventBusName": "no-such-bus"}},
	} {
		rec := doJSON11(t, p, tc.op, tc.body)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s missing bus status=%d, want 400", tc.op, rec.Code)
		}
		var doc map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &doc)
		if doc["__type"] != "ResourceNotFoundException" {
			t.Fatalf("%s __type=%v, want ResourceNotFoundException", tc.op, doc["__type"])
		}
	}

	// PutEvents matching seeded orders-rule delivers to SQS target
	rec := doJSON11(t, p, "PutEvents", map[string]any{
		"Entries": []map[string]any{{
			"Source":       "e2e.orders",
			"DetailType":   "OrderPlaced",
			"Detail":       `{"orderId":"ord-e2e-99"}`,
			"EventBusName": "default",
		}},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("PutEvents status=%d body=%s", rec.Code, rec.Body.String())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(sqsMsgs) != 1 || !strings.Contains(sqsMsgs[0], "ord-e2e-99") {
		t.Fatalf("expected SQS target delivery with ord-e2e-99, got %v", sqsMsgs)
	}

	// Under AUTO_PROVISION_DEV=false, PutRule for unknown rule returns 400 AccessDeniedException,
	// whereas ListRules and ListTargetsByRule succeed for seeded orders-rule.
	recDeny := doJSON11(t, p, "PutRule", map[string]any{
		"Name":         "new-rule",
		"EventBusName": "default",
		"EventPattern": `{"source":["a"]}`,
	})
	if recDeny.Code != http.StatusBadRequest {
		t.Fatalf("PutRule under prod cpguard status=%d, want 400", recDeny.Code)
	}
	if !strings.Contains(recDeny.Body.String(), "AccessDeniedException") {
		t.Fatalf("expected AccessDeniedException, got %s", recDeny.Body.String())
	}

	recRules := doJSON11(t, p, "ListRules", map[string]any{"EventBusName": "default"})
	if recRules.Code != http.StatusOK || !strings.Contains(recRules.Body.String(), "orders-rule") {
		t.Fatalf("ListRules failed: code=%d body=%s", recRules.Code, recRules.Body.String())
	}
	recTargets := doJSON11(t, p, "ListTargetsByRule", map[string]any{"Rule": "orders-rule", "EventBusName": "default"})
	if recTargets.Code != http.StatusOK || !strings.Contains(recTargets.Body.String(), "e2e-orders") {
		t.Fatalf("ListTargetsByRule failed: code=%d body=%s", recTargets.Code, recTargets.Body.String())
	}
}

func TestConfigSelfDialGuard(t *testing.T) {
	t.Setenv("PUBSUB_EMULATOR_HOST", "127.0.0.1:8085")
	cfg, err := ConfigFromEnv(bridgecore.Config{
		BridgeName: "aws-eventbridge",
		ListenAddr: "127.0.0.1:8085",
		Emulators:  bridgecore.Config{}.Emulators,
	}, nil)
	if err != nil {
		t.Fatalf("ConfigFromEnv: %v", err)
	}
	_ = cfg

	// Explicit self-address check
	if !isSelfAddress("127.0.0.1:8085", "127.0.0.1:8085") {
		t.Errorf("expected 127.0.0.1:8085 to be detected as self address")
	}
	if !isSelfAddress("localhost:8085", "0.0.0.0:8085") {
		t.Errorf("expected localhost:8085 vs 0.0.0.0:8085 to be detected as self address")
	}
	if isSelfAddress("127.0.0.1:18085", "127.0.0.1:8085") {
		t.Errorf("expected 127.0.0.1:18085 NOT to be detected as self address")
	}
	_ = cpguard.ClassData

	// Fail-closed EB_BUSES_JSON / EB_RULES_JSON validation
	t.Setenv("EB_BUSES_JSON", "{invalid-json")
	if _, err := ConfigFromEnv(bridgecore.Config{BridgeName: "aws-eventbridge", ListenAddr: "127.0.0.1:8085"}, nil); err == nil {
		t.Errorf("expected ConfigFromEnv error on invalid EB_BUSES_JSON")
	}
	t.Setenv("EB_BUSES_JSON", "")
	t.Setenv("EB_RULES_JSON", "{invalid-json")
	if _, err := ConfigFromEnv(bridgecore.Config{BridgeName: "aws-eventbridge", ListenAddr: "127.0.0.1:8085"}, nil); err == nil {
		t.Errorf("expected ConfigFromEnv error on invalid EB_RULES_JSON")
	}
}

func TestRuleMatchesConfigCanonicalJSON(t *testing.T) {
	_, b := newTestPipeline(t, false, "", "", codec.SchemaModeBilingualNative)
	// Seeded orders-rule has pattern `{"source":["e2e.orders","com.acme.orders"],"detail-type":["OrderPlaced","Order Created"]}`
	prettySame := `{
  "detail-type": [ "OrderPlaced", "Order Created" ],
  "source": [ "e2e.orders", "com.acme.orders" ]
}`
	if !b.RuleMatchesConfig("default", "orders-rule", prettySame, "ENABLED") {
		t.Errorf("expected RuleMatchesConfig to match semantically identical JSON with different whitespace/key order")
	}
	if b.RuleMatchesConfig("default", "orders-rule", `{"source":["other"]}`, "ENABLED") {
		t.Errorf("expected RuleMatchesConfig to reject differing JSON pattern")
	}
}

func TestEventBridgeErrorOrigins(t *testing.T) {
	p, _ := newTestPipeline(t, false, "", "", codec.SchemaModeBilingualNative)

	// 1. Unsupported op -> 400 bridge-unsupported
	rrUnsup := doJSON11(t, p, "UnsupportedOp", map[string]any{})
	if rrUnsup.Code != http.StatusBadRequest || rrUnsup.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeUnsupported) {
		t.Fatalf("UnsupportedOp = %d origin=%q, want 400 bridge-unsupported", rrUnsup.Code, rrUnsup.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}

	// 2. Missing bus -> 400 gcp-backend
	rrMiss := doJSON11(t, p, "DescribeEventBus", map[string]any{"Name": "no-such-bus"})
	if rrMiss.Code != http.StatusBadRequest || rrMiss.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginGCPBackend) {
		t.Fatalf("DescribeEventBus missing = %d origin=%q, want 400 gcp-backend", rrMiss.Code, rrMiss.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}

	// 3. Invalid pattern -> 400 bridge-validation
	rrPat := doJSON11(t, p, "TestEventPattern", map[string]any{"EventPattern": "{bad", "Event": "{}"})
	if rrPat.Code != http.StatusBadRequest || rrPat.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeValidation) {
		t.Fatalf("TestEventPattern bad = %d origin=%q, want 400 bridge-validation", rrPat.Code, rrPat.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}

	// 4. gRPC backend error mappings preserve gcp-iam / gcp-quota / gcp-backend origins
	if got := errmap.OriginFromError(errmap.FromError(mapBackendGRPCError(status.Error(codes.PermissionDenied, "denied"))), 400); got != errmap.OriginGCPIAM {
		t.Fatalf("PermissionDenied origin = %q, want gcp-iam", got)
	}
	if got := errmap.OriginFromError(errmap.FromError(mapBackendGRPCError(status.Error(codes.ResourceExhausted, "quota"))), 400); got != errmap.OriginGCPQuota {
		t.Fatalf("ResourceExhausted origin = %q, want gcp-quota", got)
	}
	if got := errmap.OriginFromError(errmap.FromError(mapBackendGRPCError(status.Error(codes.Unavailable, "down"))), 500); got != errmap.OriginGCPBackend {
		t.Fatalf("Unavailable origin = %q, want gcp-backend", got)
	}
}

func TestLiveEventarcPublishingAndSQSFanout(t *testing.T) {
	var (
		mu          sync.Mutex
		eaPaths     []string
		eaAuths     []string
		eaReasons   []string
		eaPayloads  []string
		sqsMessages []string
	)
	eaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		mu.Lock()
		eaPaths = append(eaPaths, r.URL.Path)
		eaAuths = append(eaAuths, r.Header.Get("Authorization"))
		eaReasons = append(eaReasons, r.Header.Get("X-Goog-Request-Reason"))
		eaPayloads = append(eaPayloads, string(raw))
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer eaSrv.Close()

	sqsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		mu.Lock()
		sqsMessages = append(sqsMessages, string(raw))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		_, _ = w.Write([]byte(`{"MessageId":"sqs-live-1"}`))
	}))
	defer sqsSrv.Close()

	// ConfigFromEnv honors EVENTARC_BUS_NAME and LiveGCP gating.
	t.Setenv("EVENTARC_BUS_NAME", "cohort-bus-01")
	t.Setenv("BRIDGE_STORE_DRIVER", "")
	envCfg, err := ConfigFromEnv(bridgecore.Config{
		BridgeName:   "aws-eventbridge",
		GCPProjectID: "live-proj",
		GCPRegion:    "us-central1",
	}, nil)
	if err != nil {
		t.Fatalf("ConfigFromEnv: %v", err)
	}
	if !envCfg.LiveGCP || envCfg.DefaultMessageBus != "cohort-bus-01" || envCfg.EventarcPublishingEndpoint != "https://eventarcpublishing.googleapis.com" {
		t.Fatalf("unexpected live ConfigFromEnv: %+v", envCfg)
	}

	t.Setenv("BRIDGE_STORE_DRIVER", "memory")
	memCfg, err := ConfigFromEnv(bridgecore.Config{
		BridgeName:   "aws-eventbridge",
		GCPProjectID: "live-proj",
	}, nil)
	if err != nil || memCfg.LiveGCP {
		t.Fatalf("expected LiveGCP=false when BRIDGE_STORE_DRIVER=memory, got %+v err=%v", memCfg, err)
	}

	buses, rules := DefaultE2ESeedTopology()
	cfg := Config{
		BridgeName:                 "aws-eventbridge",
		ListenAddr:                 "127.0.0.1:8085",
		GCPProjectID:               "live-proj",
		GCPRegion:                  "us-central1",
		AWSRegion:                  "us-east-1",
		AWSAccountID:               "000000000000",
		SchemaMode:                 codec.SchemaModeBilingualNative,
		MaxPutEventsBytes:          DefaultMaxPutEventsBytes,
		BackendMode:                "eventarc_advanced",
		DefaultMessageBus:          "cohort-bus-01",
		EventarcPublishingEndpoint: eaSrv.URL,
		LiveGCP:                    true,
		SQSEndpoint:                sqsSrv.URL,
		TokenProvider:              func(context.Context) (string, error) { return "adc-eventarc-tok", nil },
		SeedBuses:                  buses,
		SeedRules:                  rules,
	}
	b, err := NewBackend(cfg)
	if err != nil {
		t.Fatalf("NewBackend: %v", err)
	}
	ctx := context.Background()
	resp, err := b.PutEvents(ctx, PutEventsRequest{
		Entries: []PutEventsEntry{{
			Source:       "e2e.orders",
			DetailType:   "OrderPlaced",
			Detail:       `{"orderId":"ord-live-1"}`,
			EventBusName: "default",
		}},
	}, "", "")
	if err != nil || resp.FailedEntryCount != 0 {
		t.Fatalf("PutEvents live failed: resp=%+v err=%v", resp, err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(eaPaths) != 1 || eaPaths[0] != "/v1/projects/live-proj/locations/us-central1/messageBuses/cohort-bus-01:publish" {
		t.Fatalf("unexpected Eventarc paths: %v", eaPaths)
	}
	if eaAuths[0] != "Bearer adc-eventarc-tok" {
		t.Fatalf("expected ADC bearer token, got %q", eaAuths[0])
	}
	var pubReq struct {
		JSONMessage string `json:"jsonMessage"`
	}
	if err := json.Unmarshal([]byte(eaPayloads[0]), &pubReq); err != nil || pubReq.JSONMessage == "" {
		t.Fatalf("expected Eventarc jsonMessage payload, got %q err=%v", eaPayloads[0], err)
	}
	var ceDoc map[string]any
	if err := json.Unmarshal([]byte(pubReq.JSONMessage), &ceDoc); err != nil {
		t.Fatalf("unmarshal jsonMessage: %v", err)
	}
	if ceDoc["specversion"] != "1.0" || ceDoc["ebdetailtype"] != "OrderPlaced" {
		t.Fatalf("unexpected CloudEvent jsonMessage: %+v", ceDoc)
	}
	if len(sqsMessages) != 1 || !strings.Contains(sqsMessages[0], "ord-live-1") {
		t.Fatalf("expected SQS target fanout alongside live Eventarc publish, got %v", sqsMessages)
	}
}

func TestLiveEventarcTransient404RetryAndErrorBodyLogging(t *testing.T) {
	const secretToken = "super-secret-adc-token"

	newLiveBackend := func(t *testing.T, eaURL string) (*Backend, *[]time.Duration) {
		t.Helper()
		buses, rules := DefaultE2ESeedTopology()
		cfg := Config{
			BridgeName:                 "aws-eventbridge",
			ListenAddr:                 "127.0.0.1:8085",
			GCPProjectID:               "live-proj",
			GCPRegion:                  "us-central1",
			AWSRegion:                  "us-east-1",
			AWSAccountID:               "000000000000",
			SchemaMode:                 codec.SchemaModeBilingualNative,
			MaxPutEventsBytes:          DefaultMaxPutEventsBytes,
			BackendMode:                "eventarc_advanced",
			DefaultMessageBus:          "cohort-bus-01",
			EventarcPublishingEndpoint: eaURL,
			LiveGCP:                    true,
			TokenProvider:              func(context.Context) (string, error) { return secretToken, nil },
			SeedBuses:                  buses,
			SeedRules:                  rules,
		}
		b, err := NewBackend(cfg)
		if err != nil {
			t.Fatalf("NewBackend: %v", err)
		}
		var delays []time.Duration
		b.retryWait = func(ctx context.Context, d time.Duration) error {
			delays = append(delays, d)
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
				return nil
			}
		}
		return b, &delays
	}

	captureLogs := func(t *testing.T) *bytes.Buffer {
		t.Helper()
		var buf bytes.Buffer
		prev := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
		t.Cleanup(func() { slog.SetDefault(prev) })
		return &buf
	}

	t.Run("transient_404_twice_then_200_succeeds", func(t *testing.T) {
		logBuf := captureLogs(t)
		var attempts atomic.Int32
		var (
			mu       sync.Mutex
			payloads []string
		)
		eaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, _ := io.ReadAll(r.Body)
			mu.Lock()
			payloads = append(payloads, string(raw))
			mu.Unlock()
			n := attempts.Add(1)
			if n <= 2 {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"error":{"code":404,"message":"Bus not ready","status":"NOT_FOUND"}}`))
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{}`))
		}))
		defer eaSrv.Close()

		b, delays := newLiveBackend(t, eaSrv.URL)
		resp, err := b.PutEvents(context.Background(), PutEventsRequest{
			Entries: []PutEventsEntry{{
				Source:       "e2e.orders",
				DetailType:   "OrderPlaced",
				Detail:       `{"orderId":"ord-retry-1"}`,
				EventBusName: "default",
			}},
		}, "", "")
		if err != nil || resp.FailedEntryCount != 0 {
			t.Fatalf("PutEvents failed after transient 404s: resp=%+v err=%v", resp, err)
		}
		if got := attempts.Load(); got != 3 {
			t.Fatalf("attempts = %d, want 3", got)
		}
		if len(*delays) != 2 || (*delays)[0] != 500*time.Millisecond || (*delays)[1] != 1*time.Second {
			t.Fatalf("backoff delays = %v, want [500ms 1s]", *delays)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(payloads) != 3 {
			t.Fatalf("recorded %d payloads, want 3", len(payloads))
		}
		for i, p := range payloads {
			if !strings.Contains(p, "ord-retry-1") {
				t.Fatalf("attempt %d payload missing event body (reader not reset?): %q", i+1, p)
			}
		}

		logs := logBuf.String()
		if !strings.Contains(logs, "statusCode=404") ||
			!strings.Contains(logs, "messageBus=cohort-bus-01") ||
			!strings.Contains(logs, "attempt=1") ||
			!strings.Contains(logs, "attempt=2") ||
			!strings.Contains(logs, "Bus not ready") {
			t.Fatalf("expected structured slog.WarnContext fields for 404 retries, got %q", logs)
		}
		if strings.Contains(logs, secretToken) || strings.Contains(logs, "Bearer ") {
			t.Fatalf("bearer token leaked into logs: %q", logs)
		}
	})

	t.Run("persistent_404_exhausts_retries_and_returns_resource_not_found", func(t *testing.T) {
		logBuf := captureLogs(t)
		var attempts atomic.Int32
		eaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			attempts.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":{"code":404,"message":"MessageBus projects/live-proj/locations/us-central1/messageBuses/cohort-bus-01 not found"}} goroutine 42 [running]:`))
		}))
		defer eaSrv.Close()

		b, delays := newLiveBackend(t, eaSrv.URL)
		_, err := b.PutEvents(context.Background(), PutEventsRequest{
			Entries: []PutEventsEntry{{
				Source:       "e2e.orders",
				DetailType:   "OrderPlaced",
				Detail:       `{"orderId":"ord-404-persist"}`,
				EventBusName: "default",
			}},
		}, "", "")
		if err == nil {
			t.Fatal("expected error for persistent 404, got nil")
		}
		var de *errmap.DomainError
		if !errors.As(err, &de) {
			t.Fatalf("expected *errmap.DomainError, got %T (%v)", err, err)
		}
		if de.Kind != errmap.KindNotFound || de.HTTPStatus != http.StatusBadRequest || de.Code != "ResourceNotFoundException" || de.Message != "target Eventarc messageBus not found" {
			t.Fatalf("unexpected DomainError for persistent 404: %+v", de)
		}
		if got := attempts.Load(); got != liveEventarcMaxAttempts {
			t.Fatalf("attempts = %d, want %d", got, liveEventarcMaxAttempts)
		}
		if len(*delays) != 3 || (*delays)[0] != 500*time.Millisecond || (*delays)[1] != 1*time.Second || (*delays)[2] != 2*time.Second {
			t.Fatalf("backoff delays = %v, want [500ms 1s 2s]", *delays)
		}
		if strings.Contains(err.Error(), secretToken) || strings.Contains(err.Error(), "Bearer ") {
			t.Fatalf("bearer token leaked into error: %q", err.Error())
		}
		logs := logBuf.String()
		if !strings.Contains(logs, "attempt=4") || !strings.Contains(logs, "statusCode=404") || !strings.Contains(logs, "cohort-bus-01") {
			t.Fatalf("expected attempt=4 404 warning in logs, got %q", logs)
		}
		if strings.Contains(logs, "goroutine 42") {
			t.Fatalf("expected errmap.SanitizeWireMessage to strip stack trace from gcpError log, got %q", logs)
		}
		if strings.Contains(logs, secretToken) || strings.Contains(logs, "Bearer ") {
			t.Fatalf("bearer token leaked into logs: %q", logs)
		}
	})

	t.Run("403_fails_immediately_without_retries", func(t *testing.T) {
		logBuf := captureLogs(t)
		var attempts atomic.Int32
		eaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			attempts.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error":{"code":403,"message":"Permission denied on messageBus","status":"PERMISSION_DENIED"}}`))
		}))
		defer eaSrv.Close()

		b, delays := newLiveBackend(t, eaSrv.URL)
		_, err := b.PutEvents(context.Background(), PutEventsRequest{
			Entries: []PutEventsEntry{{
				Source:       "e2e.orders",
				DetailType:   "OrderPlaced",
				Detail:       `{"orderId":"ord-403"}`,
				EventBusName: "default",
			}},
		}, "", "")
		if err == nil {
			t.Fatal("expected error for 403, got nil")
		}
		var de *errmap.DomainError
		if !errors.As(err, &de) {
			t.Fatalf("expected *errmap.DomainError, got %T (%v)", err, err)
		}
		if de.Kind != errmap.KindPermissionDenied || de.Origin != errmap.OriginGCPIAM || de.HTTPStatus != http.StatusBadRequest || de.Code != "AccessDeniedException" {
			t.Fatalf("unexpected DomainError for 403: %+v", de)
		}
		if got := attempts.Load(); got != 1 {
			t.Fatalf("attempts = %d, want 1 (403 must not retry)", got)
		}
		if len(*delays) != 0 {
			t.Fatalf("expected 0 backoff delays for 403, got %v", *delays)
		}
		logs := logBuf.String()
		if !strings.Contains(logs, "statusCode=403") || !strings.Contains(logs, "attempt=1") || !strings.Contains(logs, "Permission denied on messageBus") {
			t.Fatalf("expected 403 diagnostic warning in logs, got %q", logs)
		}
		if strings.Contains(logs, secretToken) || strings.Contains(logs, "Bearer ") {
			t.Fatalf("bearer token leaked into logs: %q", logs)
		}
	})

	t.Run("transient_503_and_context_cancel_respected", func(t *testing.T) {
		_ = captureLogs(t)
		var attempts atomic.Int32
		eaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if attempts.Add(1) == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":{"code":503,"message":"backend temporarily unavailable"}}`))
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{}`))
		}))
		defer eaSrv.Close()

		b, delays := newLiveBackend(t, eaSrv.URL)
		resp, err := b.PutEvents(context.Background(), PutEventsRequest{
			Entries: []PutEventsEntry{{
				Source:       "e2e.orders",
				DetailType:   "OrderPlaced",
				Detail:       `{"orderId":"ord-503-ok"}`,
				EventBusName: "default",
			}},
		}, "", "")
		if err != nil || resp.FailedEntryCount != 0 {
			t.Fatalf("PutEvents failed after transient 503: resp=%+v err=%v", resp, err)
		}
		if attempts.Load() != 2 || len(*delays) != 1 {
			t.Fatalf("expected 2 attempts and 1 delay, got attempts=%d delays=%v", attempts.Load(), *delays)
		}

		// Context cancellation during retry wait must abort immediately.
		attempts.Store(0)
		ctx, cancel := context.WithCancel(context.Background())
		bCancel, _ := newLiveBackend(t, eaSrv.URL)
		bCancel.retryWait = func(waitCtx context.Context, d time.Duration) error {
			cancel()
			return waitWithContext(waitCtx, d)
		}
		_, cancelErr := bCancel.PutEvents(ctx, PutEventsRequest{
			Entries: []PutEventsEntry{{
				Source:       "e2e.orders",
				DetailType:   "OrderPlaced",
				Detail:       `{"orderId":"ord-cancel"}`,
				EventBusName: "default",
			}},
		}, "", "")
		if !errors.Is(cancelErr, context.Canceled) {
			t.Fatalf("expected context.Canceled on aborted retry wait, got %v", cancelErr)
		}
		if attempts.Load() != 1 {
			t.Fatalf("expected 1 attempt before ctx cancel stopped retry, got %d", attempts.Load())
		}
	})
}

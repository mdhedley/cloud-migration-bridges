package serverlessshims

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func testEnvMap(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := m[k]
		return v, ok
	}
}

func startTestShim(t *testing.T, authMode auth.AuthMode, readyImmediately bool) (*bridgecore.Pipeline, *httptest.Server, *RuntimeServer, *Dispatcher, string) {
	t.Helper()
	baseCfg := bridgecore.Config{
		BridgeName: "serverless-runtime-shims",
		ListenAddr: "127.0.0.1:8080",
		AuthMode:   authMode,
	}
	shimCfg, err := ConfigFromLookup(baseCfg, testEnvMap(map[string]string{
		EnvRuntimeListenAddr: "127.0.0.1:0",
	}))
	if err != nil {
		t.Fatalf("ConfigFromLookup: %v", err)
	}

	disp := NewDispatcher(shimCfg, readyImmediately)
	h := NewHandler(shimCfg, disp, nil)
	rs := NewRuntimeServer(shimCfg, disp)
	ctx, cancel := context.WithCancel(context.Background())
	rtAddr, err := rs.Start(ctx)
	if err != nil {
		cancel()
		t.Fatalf("RuntimeServer.Start: %v", err)
	}

	p, err := bridgecore.NewPipeline(ctx, bridgecore.PipelineOptions{
		Config:               baseCfg,
		ExtraReadinessPaths:  []string{"/_shim/readyz"},
		DefaultProtocol:      protocol.ProtocolUnknown,
		SkipAuthFunc:         h.SkipAuth,
		OperationClassifier:  h.OperationClassifier,
		AuditTargetExtractor: h.AuditTargetExtractor,
		ErrorHandler:         h.HandleError,
	})
	if err != nil {
		cancel()
		t.Fatalf("NewPipeline: %v", err)
	}
	p.Telemetry.Readiness.Register("backend", disp.ReadinessCheck)

	ingressSrv := httptest.NewServer(p)

	t.Cleanup(func() {
		ingressSrv.Close()
		cancel()
		_ = rs.Close(context.Background())
		_ = p.Telemetry.Shutdown(context.Background())
	})

	return p, ingressSrv, rs, disp, "http://" + rtAddr
}

func TestConfigValidationAndFirestoreCollisionGuard(t *testing.T) {
	base := bridgecore.Config{
		BridgeName: "serverless-runtime-shims",
		ListenAddr: "127.0.0.1:8080",
		AuthMode:   auth.AuthModeWorkloadPassthrough,
	}

	if _, err := ConfigFromLookup(base, testEnvMap(map[string]string{
		EnvFirestoreEmulator: "localhost:8080",
	})); err == nil {
		t.Fatal("expected FIRESTORE_EMULATOR_HOST=localhost:8080 to collide with 127.0.0.1:8080")
	}

	if _, err := ConfigFromLookup(base, testEnvMap(map[string]string{
		EnvFirestoreEmulator: "127.0.0.1:8080",
	})); err == nil {
		t.Fatal("expected FIRESTORE_EMULATOR_HOST=127.0.0.1:8080 to collide with 127.0.0.1:8080")
	}

	if _, err := ConfigFromLookup(base, testEnvMap(map[string]string{
		EnvFirestoreEmulator: "127.0.0.1:8180",
	})); err != nil {
		t.Fatalf("non-colliding FIRESTORE_EMULATOR_HOST failed: %v", err)
	}

	if _, err := ConfigFromLookup(base, testEnvMap(map[string]string{
		EnvRuntimeListenAddr: "0.0.0.0:9001",
	})); err == nil {
		t.Fatal("expected non-loopback LAMBDA_RUNTIME_LISTEN_ADDR 0.0.0.0:9001 to be rejected")
	}

	cfg, err := ConfigFromLookup(base, testEnvMap(map[string]string{
		EnvAWSLambdaRuntimeAPI: "http://127.0.0.1:9011",
		EnvShimHTTPFormat:      "APIGW_V1",
		EnvShimPubSubTarget:    "KINESIS",
		EnvKService:            "orders-fn",
	}))
	if err != nil {
		t.Fatalf("valid config failed: %v", err)
	}
	if cfg.RuntimeListenAddr != "127.0.0.1:9011" || cfg.HTTPFormat != HTTPFormatAPIGWV1 || cfg.PubSubTarget != PubSubTargetKinesis {
		t.Fatalf("unexpected parsed config: %+v", cfg)
	}
	if !strings.Contains(cfg.FunctionARN(), ":function:orders-fn:") {
		t.Fatalf("unexpected FunctionARN: %s", cfg.FunctionARN())
	}
}

func TestReadyzBypassAndInitErrorInFederatedPrincipalMode(t *testing.T) {
	_, ingressSrv, _, _, rtBase := startTestShim(t, auth.AuthModeFederatedPrincipal, true)

	// Unauthenticated GET /_shim/readyz must return 200 in FEDERATED_PRINCIPAL mode.
	r1, err := http.Get(ingressSrv.URL + "/_shim/readyz")
	if err != nil {
		t.Fatalf("GET /_shim/readyz: %v", err)
	}
	_ = r1.Body.Close()
	if r1.StatusCode != http.StatusOK {
		t.Fatalf("GET /_shim/readyz = %d, want 200", r1.StatusCode)
	}

	// Unauthenticated /_shim/azure/webhook validation must also bypass auth in FEDERATED_PRINCIPAL mode.
	whReq, _ := http.NewRequest(http.MethodPost, ingressSrv.URL+"/_shim/azure/webhook", strings.NewReader(`[{"eventType":"Microsoft.EventGrid.SubscriptionValidationEvent","data":{"validationCode":"abc-123"}}]`))
	whReq.Header.Set("Content-Type", "application/json")
	whReq.Header.Set("aeg-event-type", "SubscriptionValidation")
	whResp, err := http.DefaultClient.Do(whReq)
	if err != nil {
		t.Fatalf("POST /_shim/azure/webhook: %v", err)
	}
	whBody, _ := io.ReadAll(whResp.Body)
	_ = whResp.Body.Close()
	if whResp.StatusCode != http.StatusOK || !strings.Contains(string(whBody), "abc-123") {
		t.Fatalf("webhook validation = %d %s", whResp.StatusCode, string(whBody))
	}

	// POST /2018-06-01/runtime/init/error -> 202 and /_shim/readyz -> 503.
	initResp, err := http.Post(rtBase+"/2018-06-01/runtime/init/error", "application/json", strings.NewReader(`{"errorMessage":"bad import"}`))
	if err != nil {
		t.Fatalf("POST /init/error: %v", err)
	}
	_ = initResp.Body.Close()
	if initResp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /init/error = %d, want 202", initResp.StatusCode)
	}

	r2, err := http.Get(ingressSrv.URL + "/_shim/readyz")
	if err != nil {
		t.Fatalf("GET /_shim/readyz after init/error: %v", err)
	}
	_ = r2.Body.Close()
	if r2.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("GET /_shim/readyz after init/error = %d, want 503", r2.StatusCode)
	}
}

func TestLambdaAPIGWV2V1ShorthandStreamingAndErrors(t *testing.T) {
	_, ingressSrv, _, _, rtBase := startTestShim(t, auth.AuthModeWorkloadPassthrough, true)

	// 1. APIGW v2 binary + cookies + traceparent + base64 response + Set-Cookie.
	done := make(chan struct{})
	go func() {
		defer close(done)
		rNext, err := http.Get(rtBase + "/2018-06-01/runtime/invocation/next")
		if err != nil {
			return
		}
		defer rNext.Body.Close()
		reqID := rNext.Header.Get("Lambda-Runtime-Aws-Request-Id")
		traceHdr := rNext.Header.Get("Lambda-Runtime-Trace-Id")
		rawEv, _ := io.ReadAll(rNext.Body)
		var ev map[string]any
		_ = json.Unmarshal(rawEv, &ev)

		if ev["version"] != "2.0" || ev["isBase64Encoded"] != true || !strings.Contains(traceHdr, "4bf92f35") {
			t.Errorf("unexpected APIGW v2 event or trace: trace=%q ev=%v", traceHdr, ev)
		}

		respPayload, _ := json.Marshal(map[string]any{
			"statusCode":      201,
			"headers":         map[string]string{"x-shim": "ok"},
			"cookies":         []string{"c=1; Path=/"},
			"isBase64Encoded": true,
			"body":            base64.StdEncoding.EncodeToString([]byte("created-bytes")),
		})
		rPost, _ := http.Post(fmt.Sprintf("%s/2018-06-01/runtime/invocation/%s/response", rtBase, reqID), "application/json", bytes.NewReader(respPayload))
		if rPost != nil {
			_ = rPost.Body.Close()
		}
	}()

	req, _ := http.NewRequest(http.MethodPost, ingressSrv.URL+"/bin?k=v", bytes.NewReader([]byte{0x00, 0x01, 0xff}))
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("Cookie", "s=1; t=2")
	req.Header.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /bin: %v", err)
	}
	bodyBytes, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	<-done
	if resp.StatusCode != 201 || string(bodyBytes) != "created-bytes" || resp.Header.Get("x-shim") != "ok" {
		t.Fatalf("unexpected v2 response: status=%d body=%q headers=%v", resp.StatusCode, string(bodyBytes), resp.Header)
	}
	if len(resp.Header.Values("Set-Cookie")) != 1 {
		t.Fatalf("expected Set-Cookie header, got %v", resp.Header.Values("Set-Cookie"))
	}

	// 2. Streaming response with \x00{8} prelude.
	doneStream := make(chan struct{})
	go func() {
		defer close(doneStream)
		rNext, err := http.Get(rtBase + "/2018-06-01/runtime/invocation/next")
		if err != nil {
			return
		}
		defer rNext.Body.Close()
		reqID := rNext.Header.Get("Lambda-Runtime-Aws-Request-Id")
		prelude := append([]byte(`{"statusCode":202,"headers":{"x-stream":"yes"}}`), streamingPreludeDelimiter...)
		prelude = append(prelude, []byte("chunk-1-chunk-2")...)
		sReq, _ := http.NewRequest(http.MethodPost, fmt.Sprintf("%s/2018-06-01/runtime/invocation/%s/response", rtBase, reqID), bytes.NewReader(prelude))
		sReq.Header.Set("Lambda-Runtime-Function-Response-Mode", "streaming")
		sResp, _ := http.DefaultClient.Do(sReq)
		if sResp != nil {
			_ = sResp.Body.Close()
		}
	}()
	rStream, err := http.Get(ingressSrv.URL + "/stream")
	if err != nil {
		t.Fatalf("GET /stream: %v", err)
	}
	sb, _ := io.ReadAll(rStream.Body)
	_ = rStream.Body.Close()
	<-doneStream
	if rStream.StatusCode != 202 || rStream.Header.Get("x-stream") != "yes" || string(sb) != "chunk-1-chunk-2" {
		t.Fatalf("unexpected streaming response: status=%d body=%q", rStream.StatusCode, string(sb))
	}

	// 3. Unknown request ID -> 404.
	r404, err := http.Post(rtBase+"/2018-06-01/runtime/invocation/unknown-req-0000/response", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatalf("POST unknown: %v", err)
	}
	_ = r404.Body.Close()
	if r404.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown request ID status = %d, want 404", r404.StatusCode)
	}
}

func TestPubSubEventarcAndExtensionsAndTelemetry(t *testing.T) {
	_, ingressSrv, _, _, rtBase := startTestShim(t, auth.AuthModeWorkloadPassthrough, true)

	// Register extension + subscribe telemetry
	regReq, _ := http.NewRequest(http.MethodPost, rtBase+"/2020-01-01/extension/register", strings.NewReader(`{"events":["INVOKE","SHUTDOWN"]}`))
	regReq.Header.Set("Lambda-Extension-Name", "test-ext")
	regResp, err := http.DefaultClient.Do(regReq)
	if err != nil {
		t.Fatalf("register extension: %v", err)
	}
	_ = regResp.Body.Close()
	extID := regResp.Header.Get("Lambda-Extension-Identifier")
	if regResp.StatusCode != 200 || extID == "" {
		t.Fatalf("register failed: status=%d extID=%q", regResp.StatusCode, extID)
	}

	telReq, _ := http.NewRequest(http.MethodPut, rtBase+"/2022-07-01/telemetry", strings.NewReader(`{"schemaVersion":"2022-07-01","types":["platform"],"destination":{"protocol":"HTTP","URI":"http://127.0.0.1:9999"}}`))
	telReq.Header.Set("Lambda-Extension-Identifier", extID)
	telResp, err := http.DefaultClient.Do(telReq)
	if err != nil {
		t.Fatalf("telemetry subscribe: %v", err)
	}
	_ = telResp.Body.Close()
	if telResp.StatusCode != 200 && telResp.StatusCode != 202 {
		t.Fatalf("telemetry status = %d", telResp.StatusCode)
	}

	extEventCh := make(chan string, 1)
	go func() {
		evReq, _ := http.NewRequest(http.MethodGet, rtBase+"/2020-01-01/extension/event/next", nil)
		evReq.Header.Set("Lambda-Extension-Identifier", extID)
		evResp, err := http.DefaultClient.Do(evReq)
		if err != nil {
			return
		}
		defer evResp.Body.Close()
		b, _ := io.ReadAll(evResp.Body)
		extEventCh <- string(b)
	}()

	// Eventarc GCS finalized with '+' and space and UTF-8
	doneS3 := make(chan struct{})
	var encodedKey string
	go func() {
		defer close(doneS3)
		rNext, err := http.Get(rtBase + "/2018-06-01/runtime/invocation/next")
		if err != nil {
			return
		}
		defer rNext.Body.Close()
		reqID := rNext.Header.Get("Lambda-Runtime-Aws-Request-Id")
		var ev map[string]any
		_ = json.NewDecoder(rNext.Body).Decode(&ev)
		recs := ev["Records"].([]any)
		s3 := recs[0].(map[string]any)["s3"].(map[string]any)
		encodedKey = s3["object"].(map[string]any)["key"].(string)
		rp, _ := http.Post(fmt.Sprintf("%s/2018-06-01/runtime/invocation/%s/response", rtBase, reqID), "application/json", strings.NewReader("{}"))
		if rp != nil {
			_ = rp.Body.Close()
		}
	}()

	ceReq, _ := http.NewRequest(http.MethodPost, ingressSrv.URL+"/", strings.NewReader(`{"bucket":"uploads","name":"dir/a+b c/café.txt","size":"12","generation":"1"}`))
	ceReq.Header.Set("Content-Type", "application/json")
	ceReq.Header.Set("ce-specversion", "1.0")
	ceReq.Header.Set("ce-type", "google.cloud.storage.object.v1.finalized")
	ceReq.Header.Set("ce-id", "ce-s3-1")
	ceResp, err := http.DefaultClient.Do(ceReq)
	if err != nil {
		t.Fatalf("POST GCS CloudEvent: %v", err)
	}
	_ = ceResp.Body.Close()
	<-doneS3

	if ceResp.StatusCode != 200 {
		t.Fatalf("GCS CloudEvent status = %d", ceResp.StatusCode)
	}
	if !strings.Contains(encodedKey, "%2B") {
		t.Fatalf("expected %%2B in S3 object key, got %q", encodedKey)
	}
	decoded, err := url.QueryUnescape(encodedKey)
	if err != nil || decoded != "dir/a+b c/café.txt" {
		t.Fatalf("QueryUnescape(%q) = %q, %v", encodedKey, decoded, err)
	}

	select {
	case evJSON := <-extEventCh:
		if !strings.Contains(evJSON, `"INVOKE"`) {
			t.Fatalf("expected INVOKE extension event, got %s", evJSON)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for extension INVOKE event")
	}

	// Malformed CloudEvent JSON -> 400.
	badReq, _ := http.NewRequest(http.MethodPost, ingressSrv.URL+"/", strings.NewReader("{bad"))
	badReq.Header.Set("Content-Type", "application/cloudevents+json")
	badResp, err := http.DefaultClient.Do(badReq)
	if err != nil {
		t.Fatalf("POST bad CloudEvent: %v", err)
	}
	_ = badResp.Body.Close()
	if badResp.StatusCode != 400 {
		t.Fatalf("malformed CloudEvent status = %d, want 400", badResp.StatusCode)
	}

	// >6 MiB sync payload -> 413.
	bigBody := bytes.Repeat([]byte("Z"), 6*1024*1024+1024)
	bigReq, _ := http.NewRequest(http.MethodPost, ingressSrv.URL+"/invoke", bytes.NewReader(bigBody))
	bigReq.Header.Set("Content-Type", "application/octet-stream")
	bigResp, err := http.DefaultClient.Do(bigReq)
	if err != nil {
		t.Fatalf("POST big body: %v", err)
	}
	_ = bigResp.Body.Close()
	if bigResp.StatusCode != 413 {
		t.Fatalf(">6 MiB status = %d, want 413", bigResp.StatusCode)
	}
}

func TestConcurrencyOneSerializationAndTimeout504(t *testing.T) {
	_, ingressSrv, _, _, rtBase := startTestShim(t, auth.AuthModeWorkloadPassthrough, true)

	var active atomic.Int32
	var maxActive atomic.Int32
	var wgWorkers sync.WaitGroup

	for i := 0; i < 2; i++ {
		wgWorkers.Add(1)
		go func() {
			defer wgWorkers.Done()
			rNext, err := http.Get(rtBase + "/2018-06-01/runtime/invocation/next")
			if err != nil {
				return
			}
			defer rNext.Body.Close()
			reqID := rNext.Header.Get("Lambda-Runtime-Aws-Request-Id")

			cur := active.Add(1)
			for {
				prev := maxActive.Load()
				if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(120 * time.Millisecond)
			active.Add(-1)

			rp, _ := http.Post(fmt.Sprintf("%s/2018-06-01/runtime/invocation/%s/response", rtBase, reqID), "application/json", strings.NewReader(`{"statusCode":200,"body":"ok"}`))
			if rp != nil {
				_ = rp.Body.Close()
			}
		}()
	}

	var wgReqs sync.WaitGroup
	statuses := make([]int, 2)
	for i := 0; i < 2; i++ {
		wgReqs.Add(1)
		go func(idx int) {
			defer wgReqs.Done()
			resp, err := http.Get(fmt.Sprintf("%s/c1-%d", ingressSrv.URL, idx))
			if err == nil {
				statuses[idx] = resp.StatusCode
				_ = resp.Body.Close()
			}
		}(i)
	}

	wgReqs.Wait()
	wgWorkers.Wait()
	if statuses[0] != 200 || statuses[1] != 200 {
		t.Fatalf("expected both requests 200, got %v", statuses)
	}
	if maxActive.Load() != 1 {
		t.Fatalf("concurrency=1 violated: maxActive=%d", maxActive.Load())
	}

	// Timeout -> 504
	toReq, _ := http.NewRequest(http.MethodGet, ingressSrv.URL+"/slow", nil)
	toReq.Header.Set("X-Serverless-Timeout", "0.15")
	toResp, err := http.DefaultClient.Do(toReq)
	if err != nil {
		t.Fatalf("GET /slow: %v", err)
	}
	_ = toResp.Body.Close()
	if toResp.StatusCode != 504 {
		t.Fatalf("timeout status = %d, want 504", toResp.StatusCode)
	}
}

func TestParseEntrypointArgsAndSupervisor(t *testing.T) {
	cmd, args := ParseEntrypointArgs([]string{"--", "/lambda-entrypoint.sh", "app.handler"})
	if cmd != "/lambda-entrypoint.sh" || len(args) != 1 || args[0] != "app.handler" {
		t.Fatalf("unexpected ParseEntrypointArgs: %q %v", cmd, args)
	}
	cmdEmpty, argsEmpty := ParseEntrypointArgs(nil)
	if cmdEmpty != "" || len(argsEmpty) != 0 {
		t.Fatalf("expected empty args, got %q %v", cmdEmpty, argsEmpty)
	}
}

func TestAPIGWV1PubSubSQSFirestoreDDBAndAzureTriggers(t *testing.T) {
	_, ingressSrv, _, _, rtBase := startTestShim(t, auth.AuthModeWorkloadPassthrough, true)

	// 1. APIGW v1 shorthand & multiValueHeaders
	doneV1 := make(chan struct{})
	go func() {
		defer close(doneV1)
		rNext, err := http.Get(rtBase + "/2018-06-01/runtime/invocation/next")
		if err != nil {
			return
		}
		defer rNext.Body.Close()
		reqID := rNext.Header.Get("Lambda-Runtime-Aws-Request-Id")
		var ev map[string]any
		_ = json.NewDecoder(rNext.Body).Decode(&ev)
		if ev["httpMethod"] != "GET" || ev["multiValueHeaders"] == nil {
			t.Errorf("expected APIGW v1 fields, got %v", ev)
		}
		rp, _ := http.Post(fmt.Sprintf("%s/2018-06-01/runtime/invocation/%s/response", rtBase, reqID), "application/json", strings.NewReader(`{"statusCode":200,"body":"v1-ok"}`))
		if rp != nil {
			_ = rp.Body.Close()
		}
	}()
	v1Req, _ := http.NewRequest(http.MethodGet, ingressSrv.URL+"/v1", nil)
	v1Req.Header.Set("X-Shim-Http-Format", "APIGW_V1")
	v1Resp, err := http.DefaultClient.Do(v1Req)
	if err != nil {
		t.Fatalf("GET /v1: %v", err)
	}
	_ = v1Resp.Body.Close()
	<-doneV1
	if v1Resp.StatusCode != 200 {
		t.Fatalf("GET /v1 = %d", v1Resp.StatusCode)
	}

	// 2. Pub/Sub -> SQS batchItemFailures -> 500
	doneSQS := make(chan struct{})
	go func() {
		defer close(doneSQS)
		rNext, err := http.Get(rtBase + "/2018-06-01/runtime/invocation/next")
		if err != nil {
			return
		}
		defer rNext.Body.Close()
		reqID := rNext.Header.Get("Lambda-Runtime-Aws-Request-Id")
		var ev map[string]any
		_ = json.NewDecoder(rNext.Body).Decode(&ev)
		recs := ev["Records"].([]any)
		rec0 := recs[0].(map[string]any)
		if rec0["eventSource"] != "aws:sqs" || rec0["body"] != "order-1" {
			t.Errorf("unexpected SQS record: %v", rec0)
		}
		rp, _ := http.Post(fmt.Sprintf("%s/2018-06-01/runtime/invocation/%s/response", rtBase, reqID), "application/json", strings.NewReader(`{"batchItemFailures":[{"itemIdentifier":"m-1"}]}`))
		if rp != nil {
			_ = rp.Body.Close()
		}
	}()
	psBody := fmt.Sprintf(`{"message":{"data":%q,"messageId":"m-1","orderingKey":"grp-1"},"subscription":"projects/p/subscriptions/s"}`, base64.StdEncoding.EncodeToString([]byte("order-1")))
	psReq, _ := http.NewRequest(http.MethodPost, ingressSrv.URL+"/", strings.NewReader(psBody))
	psReq.Header.Set("Content-Type", "application/json")
	psReq.Header.Set("X-Shim-Pubsub-Target", "SQS")
	psResp, err := http.DefaultClient.Do(psReq)
	if err != nil {
		t.Fatalf("POST Pub/Sub SQS: %v", err)
	}
	_ = psResp.Body.Close()
	<-doneSQS
	if psResp.StatusCode != 500 {
		t.Fatalf("Pub/Sub batchItemFailures status = %d, want 500", psResp.StatusCode)
	}

	// 3. Firestore CloudEvent -> DynamoDB Streams
	doneDDB := make(chan struct{})
	go func() {
		defer close(doneDDB)
		rNext, err := http.Get(rtBase + "/2018-06-01/runtime/invocation/next")
		if err != nil {
			return
		}
		defer rNext.Body.Close()
		reqID := rNext.Header.Get("Lambda-Runtime-Aws-Request-Id")
		var ev map[string]any
		_ = json.NewDecoder(rNext.Body).Decode(&ev)
		rec0 := ev["Records"].([]any)[0].(map[string]any)
		ddb := rec0["dynamodb"].(map[string]any)
		newImg := ddb["NewImage"].(map[string]any)
		if rec0["eventSource"] != "aws:dynamodb" || newImg["status"].(map[string]any)["S"] != "PAID" {
			t.Errorf("unexpected DDB event: %v", ev)
		}
		rp, _ := http.Post(fmt.Sprintf("%s/2018-06-01/runtime/invocation/%s/response", rtBase, reqID), "application/json", strings.NewReader("{}"))
		if rp != nil {
			_ = rp.Body.Close()
		}
	}()
	fsReq, _ := http.NewRequest(http.MethodPost, ingressSrv.URL+"/", strings.NewReader(`{"value":{"name":"projects/p/databases/(default)/documents/Orders/1","fields":{"status":{"stringValue":"PAID"},"qty":{"integerValue":"3"}}}}`))
	fsReq.Header.Set("Content-Type", "application/json")
	fsReq.Header.Set("ce-specversion", "1.0")
	fsReq.Header.Set("ce-type", "google.cloud.firestore.document.v1.written")
	fsReq.Header.Set("ce-id", "ce-fs-1")
	fsResp, err := http.DefaultClient.Do(fsReq)
	if err != nil {
		t.Fatalf("POST Firestore CloudEvent: %v", err)
	}
	_ = fsResp.Body.Close()
	<-doneDDB
	if fsResp.StatusCode != 200 {
		t.Fatalf("Firestore CloudEvent status = %d", fsResp.StatusCode)
	}

	// 4. Azure Cosmos trigger & OPTIONS webhook
	cosResp, err := http.Post(ingressSrv.URL+"/_shim/azure/cosmos-trigger", "application/json", strings.NewReader(`[{"id":"1"}]`))
	if err != nil {
		t.Fatalf("POST cosmos-trigger: %v", err)
	}
	_ = cosResp.Body.Close()
	if cosResp.StatusCode != 200 {
		t.Fatalf("cosmos-trigger = %d", cosResp.StatusCode)
	}

	optReq, _ := http.NewRequest(http.MethodOptions, ingressSrv.URL+"/_shim/azure/webhook", nil)
	optReq.Header.Set("WebHook-Request-Origin", "eventgrid.azure.net")
	optResp, err := http.DefaultClient.Do(optReq)
	if err != nil {
		t.Fatalf("OPTIONS webhook: %v", err)
	}
	_ = optResp.Body.Close()
	if optResp.StatusCode != 200 || optResp.Header.Get("WebHook-Allowed-Origin") != "eventgrid.azure.net" {
		t.Fatalf("OPTIONS webhook = %d, origin=%q", optResp.StatusCode, optResp.Header.Get("WebHook-Allowed-Origin"))
	}
}

func TestWebhookCaseSensitivityAndUpstreamProxyGuard(t *testing.T) {
	// 1. Mixed-case /_SHIM/AZURE/WEBHOOK must fail closed (401/403) in FEDERATED_PRINCIPAL mode
	//    and never dispatch to :9001.
	_, ingressSrv, _, _, rtBase := startTestShim(t, auth.AuthModeFederatedPrincipal, true)

	var nextPolled atomic.Bool
	stopPoller := make(chan struct{})
	go func() {
		req, _ := http.NewRequest(http.MethodGet, rtBase+"/2018-06-01/runtime/invocation/next", nil)
		c := &http.Client{Timeout: 300 * time.Millisecond}
		resp, err := c.Do(req)
		if err == nil {
			nextPolled.Store(true)
			_ = resp.Body.Close()
		}
		close(stopPoller)
	}()

	for _, method := range []string{http.MethodPost, http.MethodOptions} {
		req, _ := http.NewRequest(method, ingressSrv.URL+"/_SHIM/AZURE/WEBHOOK", strings.NewReader(`[{"eventType":"Microsoft.EventGrid.SubscriptionValidationEvent","data":{"validationCode":"x"}}]`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("aeg-event-type", "SubscriptionValidation")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s /_SHIM/AZURE/WEBHOOK: %v", method, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized && resp.StatusCode != http.StatusForbidden {
			t.Fatalf("%s /_SHIM/AZURE/WEBHOOK status = %d, want 401 or 403", method, resp.StatusCode)
		}
	}
	<-stopPoller
	if nextPolled.Load() {
		t.Fatal("mixed-case /_SHIM/AZURE/WEBHOOK bypassed auth and reached :9001 dispatcher")
	}

	// 2. With AZURE_FUNCTIONS_UPSTREAM_URL set, unauthenticated bypass must validate SubscriptionValidationEvent
	//    locally and fail closed (403) without proxying arbitrary events upstream.
	var upstreamHits atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"proxied":true}`))
	}))
	defer upstream.Close()

	baseCfg := bridgecore.Config{
		BridgeName: "serverless-runtime-shims",
		ListenAddr: "127.0.0.1:8080",
		AuthMode:   auth.AuthModeFederatedPrincipal,
	}
	shimCfg, err := ConfigFromLookup(baseCfg, testEnvMap(map[string]string{
		EnvRuntimeListenAddr: "127.0.0.1:0",
		EnvAzureUpstreamURL:  upstream.URL,
	}))
	if err != nil {
		t.Fatalf("ConfigFromLookup: %v", err)
	}
	disp := NewDispatcher(shimCfg, true)
	h := NewHandler(shimCfg, disp, nil)
	p, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
		Config:               baseCfg,
		ExtraReadinessPaths:  []string{"/_shim/readyz"},
		DefaultProtocol:      protocol.ProtocolUnknown,
		SkipAuthFunc:         h.SkipAuth,
		OperationClassifier:  h.OperationClassifier,
		AuditTargetExtractor: h.AuditTargetExtractor,
		ErrorHandler:         h.HandleError,
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	defer func() { _ = p.Telemetry.Shutdown(context.Background()) }()
	srv := httptest.NewServer(p)
	defer srv.Close()

	// Unauthenticated POST with non-validation payload -> 403 and 0 upstream hits.
	evilReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/_shim/azure/webhook", strings.NewReader(`[{"eventType":"Evil.Event","data":{}}]`))
	evilReq.Header.Set("Content-Type", "application/json")
	evilReq.Header.Set("aeg-event-type", "SubscriptionValidation")
	evilResp, err := http.DefaultClient.Do(evilReq)
	if err != nil {
		t.Fatalf("evil webhook POST: %v", err)
	}
	_ = evilResp.Body.Close()
	if evilResp.StatusCode != http.StatusForbidden {
		t.Fatalf("evil webhook POST status = %d, want 403", evilResp.StatusCode)
	}
	if upstreamHits.Load() != 0 {
		t.Fatalf("expected 0 upstream hits for unauthenticated non-validation webhook, got %d", upstreamHits.Load())
	}

	// Unauthenticated POST with valid SubscriptionValidationEvent -> 200 locally and 0 upstream hits.
	valReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/_shim/azure/webhook", strings.NewReader(`[{"eventType":"Microsoft.EventGrid.SubscriptionValidationEvent","data":{"validationCode":"vc-1"}}]`))
	valReq.Header.Set("Content-Type", "application/json")
	valReq.Header.Set("aeg-event-type", "SubscriptionValidation")
	valResp, err := http.DefaultClient.Do(valReq)
	if err != nil {
		t.Fatalf("valid webhook POST: %v", err)
	}
	valBody, _ := io.ReadAll(valResp.Body)
	_ = valResp.Body.Close()
	if valResp.StatusCode != http.StatusOK || !strings.Contains(string(valBody), `"vc-1"`) {
		t.Fatalf("valid webhook POST = %d %s", valResp.StatusCode, string(valBody))
	}
	if upstreamHits.Load() != 0 {
		t.Fatalf("expected 0 upstream hits for local validation handshake, got %d", upstreamHits.Load())
	}

	// Authenticated / WORKLOAD_PASSTHROUGH caller proxies to upstream (1 hit).
	baseCfgPT := bridgecore.Config{
		BridgeName: "serverless-runtime-shims",
		ListenAddr: "127.0.0.1:8080",
		AuthMode:   auth.AuthModeWorkloadPassthrough,
	}
	shimCfgPT, err := ConfigFromLookup(baseCfgPT, testEnvMap(map[string]string{
		EnvRuntimeListenAddr: "127.0.0.1:0",
		EnvAzureUpstreamURL:  upstream.URL,
	}))
	if err != nil {
		t.Fatalf("ConfigFromLookup PT: %v", err)
	}
	hPT := NewHandler(shimCfgPT, NewDispatcher(shimCfgPT, true), nil)
	pPT, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
		Config:               baseCfgPT,
		DefaultProtocol:      protocol.ProtocolUnknown,
		SkipAuthFunc:         hPT.SkipAuth,
		OperationClassifier:  hPT.OperationClassifier,
		AuditTargetExtractor: hPT.AuditTargetExtractor,
		ErrorHandler:         hPT.HandleError,
	})
	if err != nil {
		t.Fatalf("NewPipeline PT: %v", err)
	}
	defer func() { _ = pPT.Telemetry.Shutdown(context.Background()) }()
	srvPT := httptest.NewServer(pPT)
	defer srvPT.Close()

	authResp, err := http.Post(srvPT.URL+"/_shim/azure/webhook", "application/json", strings.NewReader(`[{"eventType":"Contoso.Order","data":{"id":"1"}}]`))
	if err != nil {
		t.Fatalf("proxied webhook POST: %v", err)
	}
	_ = authResp.Body.Close()
	if authResp.StatusCode != http.StatusOK || upstreamHits.Load() != 1 {
		t.Fatalf("expected 200 and 1 upstream hit, got status=%d hits=%d", authResp.StatusCode, upstreamHits.Load())
	}
}

func TestUnheaderedLargePubSubPushAndFirestoreNullValue(t *testing.T) {
	// 1. AllowNonLoopbackPassthrough=true must STILL reject non-loopback :9001.
	baseNonLoopback := bridgecore.Config{
		BridgeName:                  "serverless-runtime-shims",
		ListenAddr:                  "0.0.0.0:8080",
		AuthMode:                    auth.AuthModeFederatedPrincipal,
		AllowNonLoopbackPassthrough: true,
	}
	if _, err := ConfigFromLookup(baseNonLoopback, testEnvMap(map[string]string{
		EnvRuntimeListenAddr: "0.0.0.0:9001",
	})); err == nil {
		t.Fatal("expected non-loopback :9001 to be rejected even when AllowNonLoopbackPassthrough=true")
	}

	_, ingressSrv, _, _, rtBase := startTestShim(t, auth.AuthModeWorkloadPassthrough, true)

	// 2. Unheadered Pub/Sub push JSON between 6 MiB and 10 MiB (~6.5 MiB) succeeds (200).
	donePS := make(chan struct{})
	go func() {
		defer close(donePS)
		rNext, err := http.Get(rtBase + "/2018-06-01/runtime/invocation/next")
		if err != nil {
			return
		}
		defer rNext.Body.Close()
		reqID := rNext.Header.Get("Lambda-Runtime-Aws-Request-Id")
		rp, _ := http.Post(fmt.Sprintf("%s/2018-06-01/runtime/invocation/%s/response", rtBase, reqID), "application/json", strings.NewReader("{}"))
		if rp != nil {
			_ = rp.Body.Close()
		}
	}()

	largePayload := bytes.Repeat([]byte("A"), 6*1024*1024+512*1024)
	psJSON := fmt.Sprintf(`{"message":{"data":%q,"messageId":"big-1"},"subscription":"projects/p/subscriptions/big"}`, base64.StdEncoding.EncodeToString(largePayload))
	psResp, err := http.Post(ingressSrv.URL+"/", "application/json", strings.NewReader(psJSON))
	if err != nil {
		t.Fatalf("POST >6 MiB unheadered Pub/Sub push: %v", err)
	}
	_ = psResp.Body.Close()
	<-donePS
	if psResp.StatusCode != http.StatusOK {
		t.Fatalf("POST >6 MiB unheadered Pub/Sub push = %d, want 200", psResp.StatusCode)
	}

	// Non-Pub/Sub ~6.5 MiB JSON still returns 413.
	nonPSJSON := fmt.Sprintf(`{"data":%q}`, strings.Repeat("B", 6*1024*1024+512*1024))
	nonPSResp, err := http.Post(ingressSrv.URL+"/sync", "application/json", strings.NewReader(nonPSJSON))
	if err != nil {
		t.Fatalf("POST >6 MiB non-Pub/Sub JSON: %v", err)
	}
	_ = nonPSResp.Body.Close()
	if nonPSResp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("POST >6 MiB non-Pub/Sub JSON = %d, want 413", nonPSResp.StatusCode)
	}

	// 3. Firestore nullValue: null produces {"NULL": true}.
	doneFS := make(chan struct{})
	var gotDeleted any
	go func() {
		defer close(doneFS)
		rNext, err := http.Get(rtBase + "/2018-06-01/runtime/invocation/next")
		if err != nil {
			return
		}
		defer rNext.Body.Close()
		reqID := rNext.Header.Get("Lambda-Runtime-Aws-Request-Id")
		var ev map[string]any
		_ = json.NewDecoder(rNext.Body).Decode(&ev)
		rec0 := ev["Records"].([]any)[0].(map[string]any)
		newImg := rec0["dynamodb"].(map[string]any)["NewImage"].(map[string]any)
		gotDeleted = newImg["deletedField"]
		rp, _ := http.Post(fmt.Sprintf("%s/2018-06-01/runtime/invocation/%s/response", rtBase, reqID), "application/json", strings.NewReader("{}"))
		if rp != nil {
			_ = rp.Body.Close()
		}
	}()
	fsReq, _ := http.NewRequest(http.MethodPost, ingressSrv.URL+"/", strings.NewReader(`{"value":{"name":"projects/p/databases/(default)/documents/Items/1","fields":{"deletedField":{"nullValue":null}}}}`))
	fsReq.Header.Set("Content-Type", "application/json")
	fsReq.Header.Set("ce-specversion", "1.0")
	fsReq.Header.Set("ce-type", "google.cloud.firestore.document.v1.written")
	fsReq.Header.Set("ce-id", "ce-fs-null")
	fsResp, err := http.DefaultClient.Do(fsReq)
	if err != nil {
		t.Fatalf("POST Firestore nullValue: %v", err)
	}
	_ = fsResp.Body.Close()
	<-doneFS
	if fsResp.StatusCode != http.StatusOK {
		t.Fatalf("Firestore nullValue status = %d", fsResp.StatusCode)
	}
	dm, ok := gotDeleted.(map[string]any)
	if !ok || dm["NULL"] != true {
		t.Fatalf("expected deletedField={NULL:true}, got %#v", gotDeleted)
	}
}

func TestGracefulShutdownDrainAndHookOrdering(t *testing.T) {
	baseCfg := bridgecore.Config{
		BridgeName: "serverless-runtime-shims",
		ListenAddr: "127.0.0.1:0",
		AuthMode:   auth.AuthModeWorkloadPassthrough,
	}
	shimCfg, err := ConfigFromLookup(baseCfg, testEnvMap(map[string]string{
		EnvRuntimeListenAddr: "127.0.0.1:0",
	}))
	if err != nil {
		t.Fatalf("ConfigFromLookup: %v", err)
	}
	disp := NewDispatcher(shimCfg, true)
	h := NewHandler(shimCfg, disp, nil)
	rs := NewRuntimeServer(shimCfg, disp)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	rtAddr, err := rs.Start(ctx)
	if err != nil {
		t.Fatalf("RuntimeServer.Start: %v", err)
	}
	rtBase := "http://" + rtAddr

	p, err := bridgecore.NewPipeline(ctx, bridgecore.PipelineOptions{
		Config:               baseCfg,
		ExtraReadinessPaths:  []string{"/_shim/readyz"},
		DefaultProtocol:      protocol.ProtocolUnknown,
		SkipAuthFunc:         h.SkipAuth,
		OperationClassifier:  h.OperationClassifier,
		AuditTargetExtractor: h.AuditTargetExtractor,
		ErrorHandler:         h.HandleError,
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	srv, err := bridgecore.NewServer(bridgecore.ServerOptions{Pipeline: p})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	var hookMu sync.Mutex
	var hookOrder []string
	var runtimeReachableDuringSupStop bool
	srv.RegisterShutdownHook(func(sctx context.Context) error {
		hookMu.Lock()
		hookOrder = append(hookOrder, "runtimeSrv.Close")
		hookMu.Unlock()
		return rs.Close(sctx)
	})
	srv.RegisterShutdownHook(func(sctx context.Context) error {
		hookMu.Lock()
		hookOrder = append(hookOrder, "sup.Stop")
		hookMu.Unlock()
		disp.BroadcastShutdown("spindown")
		// Verify :9001 is still reachable during sup.Stop before runtimeSrv.Close runs.
		r404, err := http.Post(rtBase+"/2018-06-01/runtime/invocation/check-alive/response", "application/json", strings.NewReader("{}"))
		if err == nil {
			runtimeReachableDuringSupStop = true
			_ = r404.Body.Close()
		}
		return nil
	})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	ingressBase := "http://" + ln.Addr().String()
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve(ln)
	}()

	workerGotInvoke := make(chan string, 1)
	allowWorkerRespond := make(chan struct{})
	workerDone := make(chan error, 1)
	go func() {
		rNext, err := http.Get(rtBase + "/2018-06-01/runtime/invocation/next")
		if err != nil {
			workerDone <- err
			return
		}
		reqID := rNext.Header.Get("Lambda-Runtime-Aws-Request-Id")
		_ = rNext.Body.Close()
		workerGotInvoke <- reqID
		<-allowWorkerRespond
		rp, err := http.Post(fmt.Sprintf("%s/2018-06-01/runtime/invocation/%s/response", rtBase, reqID), "application/json", strings.NewReader(`{"statusCode":200,"body":"drained-ok"}`))
		if rp != nil {
			_ = rp.Body.Close()
		}
		workerDone <- err
	}()

	// Start in-flight :8080 request.
	reqDone := make(chan int, 1)
	go func() {
		resp, err := http.Get(ingressBase + "/inflight")
		if err != nil {
			reqDone <- -1
			return
		}
		_ = resp.Body.Close()
		reqDone <- resp.StatusCode
	}()

	// Wait until worker has pulled the invocation on :9001, then cancel ctx and trigger Shutdown.
	<-workerGotInvoke
	cancel()
	shutDone := make(chan error, 1)
	go func() {
		shutCtx, sCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer sCancel()
		shutDone <- srv.Shutdown(shutCtx)
	}()

	// Let shutdown begin draining :8080, then let the worker post its response to :9001.
	time.Sleep(80 * time.Millisecond)
	close(allowWorkerRespond)

	if err := <-workerDone; err != nil {
		t.Fatalf("worker failed to post /response during drain: %v", err)
	}
	if status := <-reqDone; status != http.StatusOK {
		t.Fatalf("in-flight :8080 status = %d, want 200 (must not abort with 503)", status)
	}
	if err := <-shutDone; err != nil {
		t.Fatalf("srv.Shutdown: %v", err)
	}
	if err := <-serveDone; err != nil {
		t.Fatalf("srv.Serve: %v", err)
	}

	hookMu.Lock()
	gotOrder := slices.Clone(hookOrder)
	hookMu.Unlock()
	if !slices.Equal(gotOrder, []string{"sup.Stop", "runtimeSrv.Close"}) {
		t.Fatalf("shutdown hook order = %v, want [sup.Stop runtimeSrv.Close]", gotOrder)
	}
	if !runtimeReachableDuringSupStop {
		t.Fatal("expected :9001 to remain reachable during sup.Stop before runtimeSrv.Close")
	}
}

func TestRuntimeAPIAndTranslatorErrorOrigins(t *testing.T) {
	// 1. Standalone :9001 RuntimeServer stamps X-Bridge-Error-Origin and logs errorOrigin.
	var logBuf bytes.Buffer
	prevLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logBuf, nil)))
	defer slog.SetDefault(prevLogger)

	baseCfg := bridgecore.Config{
		BridgeName: "serverless-runtime-shims",
		ListenAddr: "127.0.0.1:8080",
		AuthMode:   auth.AuthModeWorkloadPassthrough,
	}
	shimCfg, err := ConfigFromLookup(baseCfg, testEnvMap(map[string]string{
		EnvRuntimeListenAddr: "127.0.0.1:0",
	}))
	if err != nil {
		t.Fatal(err)
	}
	disp := NewDispatcher(shimCfg, true)
	rs := NewRuntimeServer(shimCfg, disp)

	// 404 unknown endpoint -> bridge-validation
	rr404 := httptest.NewRecorder()
	rs.route(rr404, httptest.NewRequest(http.MethodGet, "/2018-06-01/runtime/unknown", nil))
	if rr404.Code != http.StatusNotFound || rr404.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeValidation) {
		t.Fatalf(":9001 404 = %d origin=%q, want 404 bridge-validation", rr404.Code, rr404.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}

	// 403 missing extension header -> bridge-auth
	rr403 := httptest.NewRecorder()
	rs.route(rr403, httptest.NewRequest(http.MethodPost, "/2020-01-01/extension/register", strings.NewReader("{}")))
	if rr403.Code != http.StatusForbidden || rr403.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeAuth) {
		t.Fatalf(":9001 403 = %d origin=%q, want 403 bridge-auth", rr403.Code, rr403.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}

	if !strings.Contains(logBuf.String(), `"errorOrigin":"bridge-validation"`) || !strings.Contains(logBuf.String(), `"errorOrigin":"bridge-auth"`) {
		t.Fatalf("expected errorOrigin in :9001 structured logs, got: %s", logBuf.String())
	}

	// 2. BRIDGE_SUPPRESS_DIAGNOSTIC_HEADERS=true suppresses header while still logging errorOrigin.
	logBuf.Reset()
	shimCfgSup := shimCfg
	shimCfgSup.Base.SuppressDiagnosticHeaders = true
	rsSup := NewRuntimeServer(shimCfgSup, disp)
	rrSup := httptest.NewRecorder()
	rsSup.route(rrSup, httptest.NewRequest(http.MethodPost, "/2020-01-01/extension/register", strings.NewReader("{}")))
	if rrSup.Code != http.StatusForbidden || rrSup.Header().Get(errmap.HeaderBridgeErrorOrigin) != "" {
		t.Fatalf(":9001 suppressed = %d origin=%q, want 403 empty", rrSup.Code, rrSup.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}
	if !strings.Contains(logBuf.String(), `"errorOrigin":"bridge-auth"`) {
		t.Fatalf("expected errorOrigin in suppressed :9001 structured logs, got: %s", logBuf.String())
	}

	// 3. Translator direct HTTP >= 400 responses stamp X-Bridge-Error-Origin.
	h := NewHandler(shimCfg, disp, nil)

	rrAPIGW := httptest.NewRecorder()
	h.writeStructuredAPIGWResponse(rrAPIGW, map[string]any{
		"statusCode": float64(http.StatusBadRequest),
		"body":       `{"error":"bad"}`,
	})
	if rrAPIGW.Code != http.StatusBadRequest || rrAPIGW.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeValidation) {
		t.Fatalf("writeStructuredAPIGWResponse(400) = %d origin=%q", rrAPIGW.Code, rrAPIGW.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}

	rrStream := httptest.NewRecorder()
	streamPayload := append([]byte(`{"statusCode":503}`), streamingPreludeDelimiter...)
	streamPayload = append(streamPayload, []byte("unavailable")...)
	h.writeSyncHTTPResponse(rrStream, InvocationResult{
		ResponseMode: "streaming",
		Payload:      streamPayload,
	})
	if rrStream.Code != http.StatusServiceUnavailable || rrStream.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginGCPBackend) {
		t.Fatalf("writeSyncHTTPResponse(streaming 503) = %d origin=%q", rrStream.Code, rrStream.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}

	rrClean := httptest.NewRecorder()
	h.writeCleanJSON(rrClean, http.StatusTooManyRequests, map[string]string{"error": "rate"})
	if rrClean.Code != http.StatusTooManyRequests || rrClean.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginGCPQuota) {
		t.Fatalf("writeCleanJSON(429) = %d origin=%q", rrClean.Code, rrClean.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}
}

func TestBilingualSNSUnwrapAPIGWV1ProtoAndAzureTriggers(t *testing.T) {
	// 1. BILINGUAL_NATIVE (default) unwraps SNS-inside-SQS {"Type":"Notification","Message":"..."}.
	_, ingressSrv, _, _, rtBase := startTestShim(t, auth.AuthModeWorkloadPassthrough, true)

	doneUnwrap := make(chan struct{})
	var unwrappedBody string
	go func() {
		defer close(doneUnwrap)
		rNext, err := http.Get(rtBase + "/2018-06-01/runtime/invocation/next")
		if err != nil {
			return
		}
		defer rNext.Body.Close()
		reqID := rNext.Header.Get("Lambda-Runtime-Aws-Request-Id")
		var ev map[string]any
		_ = json.NewDecoder(rNext.Body).Decode(&ev)
		rec0 := ev["Records"].([]any)[0].(map[string]any)
		unwrappedBody, _ = rec0["body"].(string)
		rp, _ := http.Post(fmt.Sprintf("%s/2018-06-01/runtime/invocation/%s/response", rtBase, reqID), "application/json", strings.NewReader(`{"batchItemFailures":[]}`))
		if rp != nil {
			_ = rp.Body.Close()
		}
	}()

	snsNotification := `{"Type":"Notification","MessageId":"sns-1","Message":"{\"orderId\":\"ord-99\"}"}`
	psEnvelope := fmt.Sprintf(`{"message":{"data":%q,"messageId":"m-unwrap"},"subscription":"projects/p/subscriptions/s"}`, base64.StdEncoding.EncodeToString([]byte(snsNotification)))
	psReq, _ := http.NewRequest(http.MethodPost, ingressSrv.URL+"/", strings.NewReader(psEnvelope))
	psReq.Header.Set("Content-Type", "application/json")
	psReq.Header.Set("X-Shim-Pubsub-Target", "SQS")
	psResp, err := http.DefaultClient.Do(psReq)
	if err != nil {
		t.Fatalf("POST Pub/Sub SNS-inside-SQS: %v", err)
	}
	_ = psResp.Body.Close()
	<-doneUnwrap
	if psResp.StatusCode != http.StatusOK || unwrappedBody != `{"orderId":"ord-99"}` {
		t.Fatalf("BILINGUAL_NATIVE SNS-inside-SQS: status=%d body=%q", psResp.StatusCode, unwrappedBody)
	}

	// 2. STRICT_ENVELOPE preserves SNS-inside-SQS raw envelope and sets MessageEnvelopeMode.
	strictBase := bridgecore.Config{
		BridgeName: "serverless-runtime-shims",
		ListenAddr: "127.0.0.1:8080",
		AuthMode:   auth.AuthModeWorkloadPassthrough,
		SchemaMode: "STRICT_ENVELOPE",
	}
	strictCfg, err := ConfigFromLookup(strictBase, testEnvMap(map[string]string{
		EnvRuntimeListenAddr: "127.0.0.1:0",
	}))
	if err != nil {
		t.Fatalf("ConfigFromLookup strict: %v", err)
	}
	strictH := NewHandler(strictCfg, NewDispatcher(strictCfg, true), nil)
	strictReq := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(psEnvelope))
	strictReq.Header.Set("Content-Type", "application/json")
	strictReq.Header.Set("X-Shim-Pubsub-Target", "SQS")
	strictRaw, _, err := strictH.translateInbound(strictReq, []byte(psEnvelope), false, true)
	if err != nil {
		t.Fatalf("strict translateInbound: %v", err)
	}
	var strictEv map[string]any
	if err := json.Unmarshal(strictRaw, &strictEv); err != nil {
		t.Fatalf("unmarshal strict SQS event: %v", err)
	}
	strictRec := strictEv["Records"].([]any)[0].(map[string]any)
	strictAttrs := strictRec["attributes"].(map[string]any)
	if strictRec["body"] != snsNotification || strictAttrs["MessageEnvelopeMode"] != "STRICT_ENVELOPE" {
		t.Fatalf("STRICT_ENVELOPE SQS mismatch: body=%v attrs=%v", strictRec["body"], strictAttrs)
	}

	// 3. buildAPIGWV1Event defaults empty r.Proto to HTTP/1.1.
	v1Req := httptest.NewRequest(http.MethodGet, "/v1-proto", nil)
	v1Req.Proto = ""
	v1Ev := buildAPIGWV1Event(v1Req, nil, "req-proto-1", strictCfg)
	v1RC := v1Ev["requestContext"].(map[string]any)
	if v1RC["protocol"] != "HTTP/1.1" {
		t.Fatalf("buildAPIGWV1Event empty r.Proto = %v, want HTTP/1.1", v1RC["protocol"])
	}

	// 4. Azure /_shim/azure/{timer,blob,servicebus}-trigger endpoints.
	timerResp, err := http.Post(ingressSrv.URL+"/_shim/azure/timer-trigger", "application/json", strings.NewReader(`{"last":"2026-11-30T10:00:00Z","next":"2026-11-30T10:05:00Z","isPastDue":true}`))
	if err != nil {
		t.Fatalf("POST timer-trigger: %v", err)
	}
	var timerBody map[string]any
	_ = json.NewDecoder(timerResp.Body).Decode(&timerBody)
	_ = timerResp.Body.Close()
	if timerResp.StatusCode != http.StatusOK || timerBody["IsPastDue"] != true || timerBody["ScheduleStatus"] == nil {
		t.Fatalf("timer-trigger = %d %v", timerResp.StatusCode, timerBody)
	}

	blobReq, _ := http.NewRequest(http.MethodPost, ingressSrv.URL+"/_shim/azure/blob-trigger", strings.NewReader(`{"bucket":"uploads","name":"a+b.json","size":"42","contentType":"application/json"}`))
	blobReq.Header.Set("Content-Type", "application/json")
	blobReq.Header.Set("ce-type", "google.cloud.storage.object.v1.finalized")
	blobResp, err := http.DefaultClient.Do(blobReq)
	if err != nil {
		t.Fatalf("POST blob-trigger: %v", err)
	}
	var blobBody map[string]any
	_ = json.NewDecoder(blobResp.Body).Decode(&blobBody)
	_ = blobResp.Body.Close()
	if blobResp.StatusCode != http.StatusOK || blobBody["blobTrigger"] != "uploads/a+b.json" {
		t.Fatalf("blob-trigger = %d %v", blobResp.StatusCode, blobBody)
	}

	sbPayload := fmt.Sprintf(`{"message":{"data":%q,"messageId":"sb-1","orderingKey":"sess-1","attributes":{"tenant":"acme"}},"subscription":"projects/p/subscriptions/sb","deliveryAttempt":2}`, base64.StdEncoding.EncodeToString([]byte(`{"hello":"sb"}`)))
	sbResp, err := http.Post(ingressSrv.URL+"/_shim/azure/servicebus-trigger", "application/json", strings.NewReader(sbPayload))
	if err != nil {
		t.Fatalf("POST servicebus-trigger: %v", err)
	}
	var sbBody map[string]any
	_ = json.NewDecoder(sbResp.Body).Decode(&sbBody)
	_ = sbResp.Body.Close()
	if sbResp.StatusCode != http.StatusOK || sbBody["messageId"] != "sb-1" || sbBody["sessionId"] != "sess-1" || sbBody["deliveryCount"] != float64(2) {
		t.Fatalf("servicebus-trigger = %d %v", sbResp.StatusCode, sbBody)
	}

	// Negative check: malformed JSON on /_shim/azure/timer-trigger returns 400 with X-Bridge-Error-Origin.
	badTimerResp, err := http.Post(ingressSrv.URL+"/_shim/azure/timer-trigger", "application/json", strings.NewReader("{bad"))
	if err != nil {
		t.Fatalf("POST bad timer-trigger: %v", err)
	}
	_ = badTimerResp.Body.Close()
	if badTimerResp.StatusCode != http.StatusBadRequest || badTimerResp.Header.Get(errmap.HeaderBridgeErrorOrigin) == "" {
		t.Fatalf("bad timer-trigger = %d origin=%q", badTimerResp.StatusCode, badTimerResp.Header.Get(errmap.HeaderBridgeErrorOrigin))
	}
}

func TestAzureShimHeaderStrippingAndNoRedirect(t *testing.T) {
	var seenHeaders http.Header
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenHeaders = r.Header.Clone()
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, "http://127.0.0.1:1/never-follow", http.StatusFound)
			return
		}
		w.Header().Set("Connection", "X-Upstream-Hop")
		w.Header().Set("X-Upstream-Hop", "secret-hop")
		w.Header().Set("X-Upstream-Ok", "keep")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))
	defer upstream.Close()

	h := NewHandler(Config{
		AzureUpstreamURL:  upstream.URL,
		MaxAsyncBodyBytes: 1 << 20,
	}, nil, nil)

	req := httptest.NewRequest(http.MethodGet, "/_shim/azure/api/hello", nil)
	req.Header.Set("Authorization", "Bearer caller-secret")
	req.Header.Set("Cookie", "session=secret")
	req.Header.Set("X-Bridge-Actor-Token", "actor-jwt")
	req.Header.Set("Proxy-Authorization", "Basic secret")
	req.Header.Set("Connection", "X-Client-Hop")
	req.Header.Set("X-Client-Hop", "drop-me")
	req.Header.Set("X-Forwarded-For", "10.0.0.1")
	req.Header.Set("X-App-Header", "keep-me")
	rr := httptest.NewRecorder()
	h.proxyAzureUpstream(rr, req, "/_shim/azure/api/hello")
	if rr.Code != http.StatusOK {
		t.Fatalf("proxy status = %d", rr.Code)
	}
	for _, stripped := range []string{"Authorization", "Cookie", "X-Bridge-Actor-Token", "Proxy-Authorization", "Connection", "X-Client-Hop", "X-Forwarded-For"} {
		if v := seenHeaders.Get(stripped); v != "" {
			t.Fatalf("expected inbound header %s to be stripped, got %q", stripped, v)
		}
	}
	if seenHeaders.Get("X-App-Header") != "keep-me" {
		t.Fatalf("expected X-App-Header=keep-me, got %q", seenHeaders.Get("X-App-Header"))
	}
	if rr.Header().Get("X-Upstream-Hop") != "" || rr.Header().Get("X-Upstream-Ok") != "keep" {
		t.Fatalf("unexpected response headers: %v", rr.Header())
	}

	redirReq := httptest.NewRequest(http.MethodGet, "/_shim/azure/redirect", nil)
	redirRR := httptest.NewRecorder()
	h.proxyAzureUpstream(redirRR, redirReq, "/_shim/azure/redirect")
	if redirRR.Code != http.StatusFound {
		t.Fatalf("expected redirect to return 302 without following, got %d", redirRR.Code)
	}
}

package serverless_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/mdhedley/gcp-migration-bridges/sdks/go/core"
	"github.com/mdhedley/gcp-migration-bridges/sdks/go/serverless"
	"github.com/mdhedley/gcp-migration-bridges/sdks/go/serverless/awsshim"
	"github.com/mdhedley/gcp-migration-bridges/sdks/go/serverless/azureshim"
)

func TestServerlessClientNativeAndAuditScoping(t *testing.T) {
	mux := http.NewServeMux()
	c, err := serverless.NewClient(serverless.ClientOptions[*http.ServeMux]{
		NativeClient: mux,
		SchemaMode:   core.StrictEnvelope,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if c.Native() != mux {
		t.Fatal("expected Native() to return *http.ServeMux")
	}
	if c.SchemaMode() != core.StrictEnvelope {
		t.Fatalf("SchemaMode = %s, want STRICT_ENVELOPE", c.SchemaMode())
	}

	scoped := c.ForAuditActor(core.AuditActor{Actor: "go-fn@corp.com", OIDCToken: "secret-jwt"})
	hdrs := scoped.AuditHeaders(context.Background(), core.AuditHeaderOptions{SrcOp: "lambda.Invoke"})
	if hdrs.PubSubAttributes[core.AttrCEActorSubject] != "go-fn@corp.com" {
		t.Fatalf("expected scoped actor, got %+v", hdrs.PubSubAttributes)
	}
}

func TestAwsAndAzureShimHandlers(t *testing.T) {
	// APIGW v2 + NativeHTTPRequest
	h := awsshim.APIGatewayV2Handler(func(ctx context.Context, req awsshim.APIGatewayV2Request) (awsshim.APIGatewayV2Response, error) {
		nativeReq := awsshim.NativeHTTPRequest(ctx)
		if nativeReq == nil || !req.IsBase64Encoded {
			t.Errorf("expected nativeReq and isBase64Encoded=true")
		}
		return awsshim.APIGatewayV2Response{
			StatusCode: 200,
			Headers:    map[string]string{"x-shim": "ok"},
			Body:       "v2-ok",
		}, nil
	})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/bin?k=v", bytes.NewReader([]byte{0x00, 0x01, 0xff}))
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("Cookie", "s=1; t=2")
	h.ServeHTTP(rec, req)
	if rec.Code != 200 || rec.Body.String() != "v2-ok" || rec.Header().Get("x-shim") != "ok" {
		t.Fatalf("unexpected v2 response: %d %q", rec.Code, rec.Body.String())
	}

	// SQS batchItemFailures -> 500
	sqsH := awsshim.SQSPushHandler(func(_ context.Context, ev map[string]any) (awsshim.SQSBatchResponse, error) {
		rec0 := ev["Records"].([]map[string]any)[0]
		return awsshim.SQSBatchResponse{
			BatchItemFailures: []map[string]string{{"itemIdentifier": rec0["messageId"].(string)}},
		}, nil
	})
	psBody, _ := json.Marshal(map[string]any{
		"message": map[string]any{
			"data":        base64.StdEncoding.EncodeToString([]byte("order-1")),
			"messageId":   "m-1",
			"orderingKey": "grp-1",
		},
	})
	recSQS := httptest.NewRecorder()
	sqsH.ServeHTTP(recSQS, httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(psBody)))
	if recSQS.Code != 500 {
		t.Fatalf("SQS batchItemFailures = %d, want 500", recSQS.Code)
	}

	// S3 key %2B fidelity
	enc := awsshim.EncodeS3ObjectKey("dir/a+b c/café.txt")
	if !strings.Contains(enc, "%2B") {
		t.Fatalf("expected %%2B in %q", enc)
	}
	dec, err := url.QueryUnescape(enc)
	if err != nil || dec != "dir/a+b c/café.txt" {
		t.Fatalf("QueryUnescape(%q) = %q, %v", enc, dec, err)
	}

	// Azure Event Grid webhook validation
	whH := azureshim.EventGridWebhookHandler(nil)
	recWh := httptest.NewRecorder()
	whReq := httptest.NewRequest(http.MethodPost, "/_shim/azure/webhook", strings.NewReader(`[{"eventType":"Microsoft.EventGrid.SubscriptionValidationEvent","data":{"validationCode":"go-val"}}]`))
	whReq.Header.Set("aeg-event-type", "SubscriptionValidation")
	whH.ServeHTTP(recWh, whReq)
	if recWh.Code != 200 || !strings.Contains(recWh.Body.String(), "go-val") {
		t.Fatalf("webhook validation = %d %s", recWh.Code, recWh.Body.String())
	}
}

func TestGoParityAdaptersIdempotentCloseActorPropagationAndStrictEnvelope(t *testing.T) {
	// 1. Idempotent Close() & ForAuditActor clone non-disposal
	var closeCount atomic.Int32
	client, err := serverless.NewClient(serverless.ClientOptions[string]{
		NativeClient: "native",
		OnClose: func() error {
			closeCount.Add(1)
			return nil
		},
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	clone := client.ForAuditActor(core.AuditActor{Actor: "clone@corp.com"})
	if err := clone.Close(); err != nil {
		t.Fatalf("clone.Close: %v", err)
	}
	if closeCount.Load() != 0 {
		t.Fatalf("clone.Close ran parent OnClose (%d)", closeCount.Load())
	}
	if err := client.Close(); err != nil {
		t.Fatalf("client.Close #1: %v", err)
	}
	if err := client.Close(); err != nil {
		t.Fatalf("client.Close #2: %v", err)
	}
	if closeCount.Load() != 1 {
		t.Fatalf("closeCount = %d, want 1", closeCount.Load())
	}

	// 2. APIGatewayV1Handler
	v1H := awsshim.APIGatewayV1Handler(func(ctx context.Context, req awsshim.APIGatewayV1Request) (awsshim.APIGatewayV1Response, error) {
		actor, _ := core.AuditActorFromContext(ctx)
		return awsshim.APIGatewayV1Response{
			StatusCode: 200,
			Body:       req.HTTPMethod + ":" + req.QueryStringParameters["x"] + ":" + actor.Actor,
		}, nil
	})
	recV1 := httptest.NewRecorder()
	reqV1 := httptest.NewRequest(http.MethodGet, "/v1?x=9", nil)
	reqV1.Header.Set("ce-actorsubject", "v1@corp.com")
	v1H.ServeHTTP(recV1, reqV1)
	if recV1.Code != 200 || recV1.Body.String() != "GET:9:v1@corp.com" {
		t.Fatalf("APIGatewayV1Handler = %d %q", recV1.Code, recV1.Body.String())
	}

	// 3. S3CloudEventHandler
	var s3GotKey, s3GotActor string
	s3H := awsshim.S3CloudEventHandler(func(ctx context.Context, ev map[string]any) error {
		actor, _ := core.AuditActorFromContext(ctx)
		s3GotActor = actor.Actor
		recs := ev["Records"].([]map[string]any)
		s3GotKey = recs[0]["s3"].(map[string]any)["object"].(map[string]any)["key"].(string)
		return nil
	})
	recS3 := httptest.NewRecorder()
	reqS3 := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"bucket":"b","name":"a+b.txt","size":"5"}`))
	reqS3.Header.Set("ce-actorsubject", "s3@corp.com")
	s3H.ServeHTTP(recS3, reqS3)
	if recS3.Code != 200 || !strings.Contains(s3GotKey, "%2B") || s3GotActor != "s3@corp.com" {
		t.Fatalf("S3CloudEventHandler code=%d key=%q actor=%q", recS3.Code, s3GotKey, s3GotActor)
	}
	recS3Bad := httptest.NewRecorder()
	s3H.ServeHTTP(recS3Bad, httptest.NewRequest(http.MethodPost, "/", strings.NewReader("{bad")))
	if recS3Bad.Code != 400 {
		t.Fatalf("S3 malformed = %d, want 400", recS3Bad.Code)
	}

	// 4. DynamoDBCloudEventHandler + FirestoreFieldsToDdb
	ddbAll := awsshim.FirestoreFieldsToDdb(map[string]any{
		"s":   map[string]any{"stringValue": "ok"},
		"i":   map[string]any{"integerValue": "42"},
		"d":   map[string]any{"doubleValue": 3.14},
		"b":   map[string]any{"booleanValue": true},
		"n":   map[string]any{"nullValue": nil},
		"by":  map[string]any{"bytesValue": "AQID"},
		"ts":  map[string]any{"timestampValue": "2026-01-01T00:00:00Z"},
		"ref": map[string]any{"referenceValue": "projects/p/databases/(default)/documents/a/1"},
		"arr": map[string]any{"arrayValue": map[string]any{"values": []any{map[string]any{"stringValue": "x"}}}},
		"mp":  map[string]any{"mapValue": map[string]any{"fields": map[string]any{"k": map[string]any{"stringValue": "v"}}}},
	})
	if ddbAll["n"].(map[string]any)["NULL"] != true || len(ddbAll["arr"].(map[string]any)["L"].([]any)) != 1 {
		t.Fatalf("FirestoreFieldsToDdb unexpected: %+v", ddbAll)
	}

	var ddbActor string
	ddbH := awsshim.DynamoDBCloudEventHandler(func(ctx context.Context, ev map[string]any) error {
		actor, _ := core.AuditActorFromContext(ctx)
		ddbActor = actor.Actor
		rec0 := ev["Records"].([]map[string]any)[0]
		if rec0["dynamodb"].(map[string]any)["NewImage"].(map[string]any)["status"].(map[string]any)["S"] != "PAID" {
			return errors.New("missing NewImage.status")
		}
		return nil
	})
	recDDB := httptest.NewRecorder()
	reqDDB := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"value":{"fields":{"status":{"stringValue":"PAID"}}}}`))
	reqDDB.Header.Set("ce-actorsubject", "ddb@corp.com")
	ddbH.ServeHTTP(recDDB, reqDDB)
	if recDDB.Code != 200 || ddbActor != "ddb@corp.com" {
		t.Fatalf("DynamoDBCloudEventHandler code=%d actor=%q", recDDB.Code, ddbActor)
	}

	// 5. EventBridgeHandler
	var ebDT, ebActor string
	ebH := awsshim.EventBridgeHandler(func(ctx context.Context, ev map[string]any) error {
		actor, _ := core.AuditActorFromContext(ctx)
		ebActor = actor.Actor
		ebDT, _ = ev["detail-type"].(string)
		return nil
	})
	recEB := httptest.NewRecorder()
	reqEB := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"id":1}`))
	reqEB.Header.Set("ce-type", "order.created")
	reqEB.Header.Set("ce-actorsubject", "eb@corp.com")
	ebH.ServeHTTP(recEB, reqEB)
	if recEB.Code != 200 || ebDT != "order.created" || ebActor != "eb@corp.com" {
		t.Fatalf("EventBridgeHandler code=%d dt=%q actor=%q", recEB.Code, ebDT, ebActor)
	}

	// 6. azureshim HTTPHandler & CosmosTriggerHandler
	azHTTP := azureshim.HTTPHandlerWithOptions(func(ctx context.Context, _ *http.Request) (azureshim.HTTPResponse, error) {
		actor, _ := core.AuditActorFromContext(ctx)
		return azureshim.HTTPResponse{StatusCode: 202, Body: []byte(actor.Actor)}, nil
	}, azureshim.HandlerOptions{SchemaMode: core.StrictEnvelope})
	recAzH := httptest.NewRecorder()
	reqAzH := httptest.NewRequest(http.MethodGet, "/api/orders", nil)
	reqAzH.Header.Set("ce-actorsubject", "az@corp.com")
	azHTTP.ServeHTTP(recAzH, reqAzH)
	if recAzH.Code != 202 || recAzH.Body.String() != "az@corp.com" || recAzH.Header().Get("x-ms-invocation-id") == "" {
		t.Fatalf("azureshim.HTTPHandler = %d %q hdr=%v", recAzH.Code, recAzH.Body.String(), recAzH.Header())
	}

	var cosDocs int
	var cosActor string
	azCos := azureshim.CosmosTriggerHandler(func(ctx context.Context, docs []map[string]any) error {
		actor, _ := core.AuditActorFromContext(ctx)
		cosActor = actor.Actor
		cosDocs = len(docs)
		return nil
	})
	recCos := httptest.NewRecorder()
	reqCos := httptest.NewRequest(http.MethodPost, "/_shim/azure/cosmos-trigger", strings.NewReader(`[{"id":"1"},{"id":"2"}]`))
	reqCos.Header.Set("ce-actorsubject", "cos@corp.com")
	azCos.ServeHTTP(recCos, reqCos)
	if recCos.Code != 200 || cosDocs != 2 || cosActor != "cos@corp.com" {
		t.Fatalf("CosmosTriggerHandler code=%d docs=%d actor=%q", recCos.Code, cosDocs, cosActor)
	}

	// 7. StrictEnvelope vs BilingualNative (HTTP v2, SQS, S3)
	v2Strict := awsshim.APIGatewayV2HandlerWithOptions(func(_ context.Context, _ awsshim.APIGatewayV2Request) (awsshim.APIGatewayV2Response, error) {
		return awsshim.APIGatewayV2Response{StatusCode: 200, Body: "ok"}, nil
	}, awsshim.HandlerOptions{SchemaMode: core.StrictEnvelope})
	recSt := httptest.NewRecorder()
	reqSt := httptest.NewRequest(http.MethodGet, "/", nil)
	reqSt.Header.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	v2Strict.ServeHTTP(recSt, reqSt)
	if recSt.Header().Get("x-amzn-requestid") == "" || recSt.Header().Get("x-amzn-trace-id") == "" {
		t.Fatalf("expected strict AWS headers, got %v", recSt.Header())
	}
	rec413 := httptest.NewRecorder()
	v2Strict.ServeHTTP(rec413, httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(make([]byte, 6*1024*1024+1))))
	if rec413.Code != 413 {
		t.Fatalf("STRICT_ENVELOPE >6 MiB = %d, want 413", rec413.Code)
	}

	snsWrapped := base64.StdEncoding.EncodeToString([]byte(`{"Type":"Notification","Message":"unwrapped"}`))
	psSns := []byte(`{"message":{"data":"` + snsWrapped + `"}}`)
	var sqsBiBody, sqsStBody, sqsStMode string
	awsshim.SQSPushHandlerWithOptions(func(_ context.Context, ev map[string]any) (awsshim.SQSBatchResponse, error) {
		sqsBiBody = ev["Records"].([]map[string]any)[0]["body"].(string)
		return awsshim.SQSBatchResponse{}, nil
	}, awsshim.HandlerOptions{SchemaMode: core.BilingualNative}).ServeHTTP(
		httptest.NewRecorder(),
		httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(psSns)),
	)
	awsshim.SQSPushHandlerWithOptions(func(_ context.Context, ev map[string]any) (awsshim.SQSBatchResponse, error) {
		rec0 := ev["Records"].([]map[string]any)[0]
		sqsStBody = rec0["body"].(string)
		sqsStMode = rec0["attributes"].(map[string]string)["MessageEnvelopeMode"]
		return awsshim.SQSBatchResponse{}, nil
	}, awsshim.HandlerOptions{SchemaMode: core.StrictEnvelope}).ServeHTTP(
		httptest.NewRecorder(),
		httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(psSns)),
	)
	if sqsBiBody != "unwrapped" || !strings.Contains(sqsStBody, "Notification") || sqsStMode != "STRICT_ENVELOPE" {
		t.Fatalf("SQS schema mode mismatch: bi=%q st=%q mode=%q", sqsBiBody, sqsStBody, sqsStMode)
	}

	s3Strict := awsshim.S3CloudEventHandlerWithOptions(nil, awsshim.HandlerOptions{SchemaMode: core.StrictEnvelope})
	recTestEv := httptest.NewRecorder()
	s3Strict.ServeHTTP(recTestEv, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"Event":"s3:TestEvent"}`)))
	if recTestEv.Code != 200 || !strings.Contains(recTestEv.Body.String(), "s3:TestEvent") {
		t.Fatalf("S3 s3:TestEvent = %d %s", recTestEv.Code, recTestEv.Body.String())
	}
}

func TestSQSPushValidationNegativeCases(t *testing.T) {
	sqsH := awsshim.SQSPushHandler(func(_ context.Context, ev map[string]any) (awsshim.SQSBatchResponse, error) {
		return awsshim.SQSBatchResponse{}, nil
	})
	badPayloads := []string{
		`null`,
		`{"message":"bad"}`,
		`{"message":{"data":1234}}`,
		`{"message":{"data":"not-valid-b64!!!"}}`,
		`{"message":{"data":"aGVsbG8=\n"}}`,
		`{"message":{"data":"aGVsbG8=\r\n"}}`,
		`{"message":{"data":"//4="}}`,
		`{"message":{"data":"","attributes":"bad"}}`,
		`{"message":{"data":""},"deliveryAttempt":{"bad":1}}`,
		`{"message":{"data":""},"deliveryAttempt":true}`,
		`{"message":{"data":""},"deliveryAttempt":"2"}`,
	}
	for _, payload := range badPayloads {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(payload))
		sqsH.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("payload %s returned status %d, want 400 (body=%s)", payload, rec.Code, rec.Body.String())
		}
	}

	cosH := azureshim.CosmosTriggerHandler(func(_ context.Context, docs []map[string]any) error {
		return nil
	})
	for _, payload := range []string{`null`, `[null]`, `123`, `{"Documents":"bad"}`, `{"Documents":[null]}`} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(payload))
		cosH.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("cosmos payload %s returned status %d, want 400 (body=%s)", payload, rec.Code, rec.Body.String())
		}
	}

	whH := azureshim.EventGridWebhookHandler(func(_ context.Context, events []map[string]any) error {
		return nil
	})
	for _, payload := range []string{`null`, `[null]`, `123`} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(payload))
		whH.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("webhook payload %s returned status %d, want 400 (body=%s)", payload, rec.Code, rec.Body.String())
		}
	}
}

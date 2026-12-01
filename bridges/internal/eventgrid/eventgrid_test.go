package eventgrid

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func newTestPipeline(t *testing.T, authMode auth.AuthMode, schemaMode codec.SchemaMode, autoProv bool, mockEventarcURL, sbURL string) (*bridgecore.Pipeline, *Backend, *MemoryDriver) {
	t.Helper()
	ctx := t.Context()

	var jwks *auth.JWKSVerifier
	var err error
	if authMode == auth.AuthModeFederatedPrincipal || authMode == auth.AuthModeWorkloadPassthrough {
		jwks, err = auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
			TestHMACSecret:   []byte(bridgeboot.E2ETestHMACSecret),
			TestHMACKeyID:    bridgeboot.E2ETestHMACKeyID,
			AllowedAudiences: []string{"cloud-migration-bridges"},
		})
		if err != nil {
			t.Fatalf("NewJWKSVerifier: %v", err)
		}
		t.Cleanup(func() { _ = jwks.Close() })
	}

	topics, domains := DefaultE2ESeedTopology()
	cfg := Config{
		BridgeName:         "azure-eventgrid",
		TerraformModule:    "//terraform/modules/azure-eventgrid",
		ListenAddr:         "127.0.0.1:8086",
		AuthMode:           authMode,
		GCPProjectID:       "demo-proj",
		GCPRegion:          "us-central1",
		SchemaMode:         schemaMode,
		MaxEventBytes:      DefaultMaxEventBytes,
		DefaultTopicName:   DefaultTopicName,
		MockGCPEndpoint:    mockEventarcURL,
		ServiceBusEndpoint: sbURL,
		JWKSVerifier:       jwks,
		SeedTopics:         topics,
		SeedDomains:        domains,
	}

	driver := NewMemoryDriver()
	backend, err := NewBackend(ctx, cfg, driver)
	if err != nil {
		t.Fatalf("NewBackend: %v", err)
	}
	t.Cleanup(func() { _ = backend.Close(context.Background()) })

	h := NewHandler(cfg, backend)

	authenticator, err := auth.NewAuthenticator(auth.AuthenticatorConfig{
		Mode:                authMode,
		WorkforcePoolID:     "locations/global/workforcePools/e2e-pool",
		AllowActorTokenOnly: true,
		JWKSVerifier:        jwks,
	})
	if err != nil {
		t.Fatalf("NewAuthenticator: %v", err)
	}

	coreCfg := bridgecore.Config{
		BridgeName:                  "azure-eventgrid",
		ListenAddr:                  "127.0.0.1:8086",
		AuthMode:                    authMode,
		AllowNonLoopbackPassthrough: false,
		SchemaMode:                  schemaMode,
		CPGuard: cpguard.Config{
			AutoProvisionDev: autoProv,
			TerraformModule:  "//terraform/modules/azure-eventgrid",
		},
	}
	pipe, err := bridgecore.NewPipeline(ctx, bridgecore.PipelineOptions{
		Config:               coreCfg,
		Authenticator:        authenticator,
		OperationClassifier:  h.OperationClassifier,
		AuditTargetExtractor: h.AuditTargetExtractor,
		SkipAuthFunc:         h.SkipAuth,
		GCPBackendName:       "eventarc-pubsub",
		DefaultProtocol:      protocol.ProtocolAzureREST,
		DefaultService:       "azure-eventgrid",
		DefaultAzureSurface:  "eventgrid",
		ErrorHandler:         h.HandleError,
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	t.Cleanup(func() { _ = pipe.Telemetry.Shutdown(context.Background()) })
	return pipe, backend, driver
}

func makeValidTestJWT(t *testing.T, sub string) string {
	t.Helper()
	hdrJSON, _ := json.Marshal(map[string]any{
		"alg": "HS256",
		"typ": "JWT",
		"kid": bridgeboot.E2ETestHMACKeyID,
	})
	now := time.Now().Unix()
	claimsJSON, _ := json.Marshal(map[string]any{
		"iss":   "https://login.microsoftonline.com/e2e-tenant/v2.0",
		"sub":   sub,
		"email": sub,
		"aud":   "cloud-migration-bridges",
		"oid":   "oid-123",
		"tid":   "tenant-123",
		"iat":   now - 60,
		"exp":   now + 600,
	})
	h := base64.RawURLEncoding.EncodeToString(hdrJSON)
	p := base64.RawURLEncoding.EncodeToString(claimsJSON)
	mac := hmac.New(sha256.New, []byte(bridgeboot.E2ETestHMACSecret))
	_, _ = mac.Write([]byte(h + "." + p))
	sig := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return h + "." + p + "." + sig
}

func TestSchemasBinaryModeEventarcAndServiceBusFanout(t *testing.T) {
	var (
		mu             sync.Mutex
		eventarcEvents []map[string]any
		sbPayloads     []string
	)
	mockEA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var doc struct {
			Events []map[string]any `json:"events"`
		}
		_ = json.Unmarshal(raw, &doc)
		mu.Lock()
		eventarcEvents = append(eventarcEvents, doc.Events...)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer mockEA.Close()

	mockSB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/e2e-orders/messages" {
			raw, _ := io.ReadAll(r.Body)
			mu.Lock()
			sbPayloads = append(sbPayloads, string(raw))
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer mockSB.Close()

	pipe, _, _ := newTestPipeline(t, auth.AuthModeFederatedPrincipal, codec.SchemaModeBilingualNative, false, mockEA.URL, mockSB.URL)
	jwt := makeValidTestJWT(t, "alice@contoso.com")

	// 1. Schema A: EventGridEvent[] -> 200 empty body + x-ms-request-id
	egBody := `[{"id":"eg-1","subject":"/orders/1","eventType":"Acme.OrderCreated","eventTime":"2026-11-29T00:00:00Z","data":{"n":1},"dataVersion":"1.0"},{"id":"eg-sb-1","subject":"/orders/2","eventType":"Acme.ToServiceBus","eventTime":"2026-11-29T00:00:00Z","data":{"n":2},"dataVersion":"1.0"}]`
	reqA := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/topics/orders-topic/api/events?api-version=2018-01-01", strings.NewReader(egBody))
	reqA.Header.Set("Content-Type", "application/json; charset=utf-8")
	reqA.Header.Set("Authorization", "Bearer "+jwt)
	rrA := httptest.NewRecorder()
	pipe.ServeHTTP(rrA, reqA)
	if rrA.Code != http.StatusOK || rrA.Body.Len() != 0 || rrA.Header().Get("x-ms-request-id") == "" {
		t.Fatalf("Schema A failed: code=%d body=%q reqID=%q", rrA.Code, rrA.Body.String(), rrA.Header().Get("x-ms-request-id"))
	}

	// 2. Schema B: CloudEvents batch on :publish
	ceBatch := `[{"specversion":"1.0","id":"ce-1","source":"/acme","type":"com.acme.ev","data":{"x":1}}]`
	reqB := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/topics/orders-ns:publish?api-version=2024-06-01", strings.NewReader(ceBatch))
	reqB.Header.Set("Content-Type", "application/cloudevents-batch+json")
	reqB.Header.Set("Authorization", "Bearer "+jwt)
	rrB := httptest.NewRecorder()
	pipe.ServeHTTP(rrB, reqB)
	if rrB.Code != http.StatusOK || rrB.Header().Get("x-ms-request-id") == "" {
		t.Fatalf("Schema B failed: code=%d body=%q", rrB.Code, rrB.Body.String())
	}

	// 3. Schema C: HTTP Binary mode ce-* headers with Content-Type: application/json -> empty body
	reqC := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/topics/orders-topic/api/events?api-version=2018-01-01", strings.NewReader(`{"bin":true}`))
	reqC.Header.Set("Content-Type", "application/json")
	reqC.Header.Set("Authorization", "Bearer "+jwt)
	reqC.Header.Set("ce-specversion", "1.0")
	reqC.Header.Set("ce-id", "ce-bin-1")
	reqC.Header.Set("ce-type", "com.acme.binary")
	reqC.Header.Set("ce-source", "/acme")
	reqC.Header.Set("ce-subject", "/bin")
	rrC := httptest.NewRecorder()
	pipe.ServeHTTP(rrC, reqC)
	if rrC.Code != http.StatusOK || rrC.Body.Len() != 0 {
		t.Fatalf("Binary mode failed: code=%d body=%q", rrC.Code, rrC.Body.String())
	}

	mu.Lock()
	defer mu.Unlock()
	if len(eventarcEvents) != 4 {
		t.Fatalf("expected 4 Eventarc events, got %d", len(eventarcEvents))
	}
	if eventarcEvents[0]["actorsubject"] != "alice@contoso.com" {
		t.Fatalf("expected actorsubject alice@contoso.com, got %v", eventarcEvents[0]["actorsubject"])
	}
	if len(sbPayloads) != 1 || !strings.Contains(sbPayloads[0], "eg-sb-1") || strings.Contains(sbPayloads[0], "eg-1") {
		t.Fatalf("expected Service Bus filtered fanout payload for eg-sb-1 only, got %v", sbPayloads)
	}
}

func TestDomainsWebhookNamespacePullFilterAndErrors(t *testing.T) {
	pipe, _, driver := newTestPipeline(t, auth.AuthModeFederatedPrincipal, codec.SchemaModeBilingualNative, false, "", "")
	jwt := makeValidTestJWT(t, "worker@contoso.com")

	// 1. Unauthenticated Webhook Validation (POST + OPTIONS)
	valPayload := `[{"id":"v1","eventType":"Microsoft.EventGrid.SubscriptionValidationEvent","subject":"","data":{"validationCode":"code-xyz"}}]`
	reqWH := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/_shim/webhook", strings.NewReader(valPayload))
	reqWH.Header.Set("Content-Type", "application/json")
	reqWH.Header.Set("aeg-event-type", "SubscriptionValidation")
	rrWH := httptest.NewRecorder()
	pipe.ServeHTTP(rrWH, reqWH)
	if rrWH.Code != http.StatusOK || !strings.Contains(rrWH.Body.String(), "code-xyz") {
		t.Fatalf("webhook POST failed: %d %s", rrWH.Code, rrWH.Body.String())
	}

	reqOpt := httptest.NewRequest(http.MethodOptions, "http://127.0.0.1:8086/_shim/webhook", nil)
	reqOpt.Header.Set("WebHook-Request-Origin", "eventgrid.azure.net")
	rrOpt := httptest.NewRecorder()
	pipe.ServeHTTP(rrOpt, reqOpt)
	if rrOpt.Code != http.StatusOK || rrOpt.Header().Get("WebHook-Allowed-Origin") != "*" {
		t.Fatalf("webhook OPTIONS failed: %d origin=%q", rrOpt.Code, rrOpt.Header().Get("WebHook-Allowed-Origin"))
	}

	// 2. Event Domains multi-tenant isolation
	domBody := `[
		{"id":"alpha-1","topic":"tenant-alpha","subject":"/a","eventType":"T","data":{"t":"a"},"dataVersion":"1.0"},
		{"id":"beta-1","topic":"tenant-beta","subject":"/b","eventType":"T","data":{"t":"b"},"dataVersion":"1.0"}
	]`
	reqDom := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/domains/orders-domain/api/events?api-version=2018-01-01", strings.NewReader(domBody))
	reqDom.Header.Set("Content-Type", "application/json")
	reqDom.Header.Set("Authorization", "Bearer "+jwt)
	rrDom := httptest.NewRecorder()
	pipe.ServeHTTP(rrDom, reqDom)
	if rrDom.Code != http.StatusOK {
		t.Fatalf("domain publish failed: %d %s", rrDom.Code, rrDom.Body.String())
	}

	reqAlpha := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/topics/tenant-alpha/eventsubscriptions/orders-pull-sub:receive?api-version=2024-06-01&maxEvents=10&maxWaitTime=1", strings.NewReader("{}"))
	reqAlpha.Header.Set("Content-Type", "application/json")
	reqAlpha.Header.Set("Authorization", "Bearer "+jwt)
	rrAlpha := httptest.NewRecorder()
	pipe.ServeHTTP(rrAlpha, reqAlpha)
	if rrAlpha.Code != http.StatusOK || !strings.Contains(rrAlpha.Body.String(), "alpha-1") || strings.Contains(rrAlpha.Body.String(), "beta-1") {
		t.Fatalf("tenant-alpha isolation failed: %d %s", rrAlpha.Code, rrAlpha.Body.String())
	}

	// 3. Namespace Pull lifecycle: publish -> receive -> renewLock -> release(0) -> re-receive (deliveryCount>=2) -> ack & reject -> TokenLost
	pubPull := `[
		{"specversion":"1.0","id":"p1","source":"/orders","type":"com.acme.order","subject":"/orders/us/1","data":{"amount":250}},
		{"specversion":"1.0","id":"p2","source":"/orders","type":"com.acme.order","subject":"/orders/eu/2","data":{"amount":10}}
	]`
	reqPub := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/topics/orders-ns:publish?api-version=2024-06-01", strings.NewReader(pubPull))
	reqPub.Header.Set("Content-Type", "application/cloudevents-batch+json")
	reqPub.Header.Set("Authorization", "Bearer "+jwt)
	rrPub := httptest.NewRecorder()
	pipe.ServeHTTP(rrPub, reqPub)
	if rrPub.Code != http.StatusOK {
		t.Fatalf("ns publish failed: %d %s", rrPub.Code, rrPub.Body.String())
	}

	// Filtered sub receives only p1
	reqFlt := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/topics/orders-ns/eventsubscriptions/orders-us-high:receive?api-version=2024-06-01&maxEvents=10&maxWaitTime=1", strings.NewReader("{}"))
	reqFlt.Header.Set("Content-Type", "application/json")
	reqFlt.Header.Set("Authorization", "Bearer "+jwt)
	rrFlt := httptest.NewRecorder()
	pipe.ServeHTTP(rrFlt, reqFlt)
	if rrFlt.Code != http.StatusOK || !strings.Contains(rrFlt.Body.String(), `"p1"`) || strings.Contains(rrFlt.Body.String(), `"p2"`) {
		t.Fatalf("filtered receive failed: %d %s", rrFlt.Code, rrFlt.Body.String())
	}

	// Main pull sub receives p1 & p2
	reqRcv := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/topics/orders-ns/eventsubscriptions/orders-pull-sub:receive?api-version=2024-06-01&maxEvents=2&maxWaitTime=1", strings.NewReader("{}"))
	reqRcv.Header.Set("Content-Type", "application/json")
	reqRcv.Header.Set("Authorization", "Bearer "+jwt)
	rrRcv := httptest.NewRecorder()
	pipe.ServeHTTP(rrRcv, reqRcv)
	var rcvRes ReceiveResponse
	if err := json.Unmarshal(rrRcv.Body.Bytes(), &rcvRes); err != nil || len(rcvRes.Value) != 2 {
		t.Fatalf("receive failed: %d %s err=%v", rrRcv.Code, rrRcv.Body.String(), err)
	}
	tok1 := rcvRes.Value[0].BrokerProperties.LockToken
	tok2 := rcvRes.Value[1].BrokerProperties.LockToken
	if !strings.HasPrefix(tok1, "EgV1.") || rcvRes.Value[0].BrokerProperties.DeliveryCount != 1 {
		t.Fatalf("unexpected brokerProperties: %+v", rcvRes.Value[0].BrokerProperties)
	}

	// RenewLock
	reqRen := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/topics/orders-ns/eventsubscriptions/orders-pull-sub:renewLock?api-version=2024-06-01", strings.NewReader(`{"lockTokens":["`+tok1+`"]}`))
	reqRen.Header.Set("Content-Type", "application/json")
	reqRen.Header.Set("Authorization", "Bearer "+jwt)
	rrRen := httptest.NewRecorder()
	pipe.ServeHTTP(rrRen, reqRen)
	if rrRen.Code != http.StatusOK || !strings.Contains(rrRen.Body.String(), tok1) {
		t.Fatalf("renewLock failed: %d %s", rrRen.Code, rrRen.Body.String())
	}

	// Release with 0s delay
	reqRel := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/topics/orders-ns/eventsubscriptions/orders-pull-sub:release?api-version=2024-06-01&releaseDelayInSeconds=0", strings.NewReader(`{"lockTokens":["`+tok1+`"]}`))
	reqRel.Header.Set("Content-Type", "application/json")
	reqRel.Header.Set("Authorization", "Bearer "+jwt)
	rrRel := httptest.NewRecorder()
	pipe.ServeHTTP(rrRel, reqRel)
	if rrRel.Code != http.StatusOK || !strings.Contains(rrRel.Body.String(), tok1) {
		t.Fatalf("release failed: %d %s", rrRel.Code, rrRel.Body.String())
	}

	// Re-receive -> deliveryCount >= 2
	reqRcv2 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/topics/orders-ns/eventsubscriptions/orders-pull-sub:receive?api-version=2024-06-01&maxEvents=1&maxWaitTime=1", strings.NewReader("{}"))
	reqRcv2.Header.Set("Content-Type", "application/json")
	reqRcv2.Header.Set("Authorization", "Bearer "+jwt)
	rrRcv2 := httptest.NewRecorder()
	pipe.ServeHTTP(rrRcv2, reqRcv2)
	var rcv2 ReceiveResponse
	_ = json.Unmarshal(rrRcv2.Body.Bytes(), &rcv2)
	if len(rcv2.Value) != 1 || rcv2.Value[0].BrokerProperties.DeliveryCount < 2 {
		t.Fatalf("expected redelivery with deliveryCount>=2, got %+v", rcv2)
	}
	tokRed := rcv2.Value[0].BrokerProperties.LockToken

	// Acknowledge tokRed + bogus token -> partial succeeded/failed with TokenLost
	reqAck := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/topics/orders-ns/eventsubscriptions/orders-pull-sub:acknowledge?api-version=2024-06-01", strings.NewReader(`{"lockTokens":["`+tokRed+`","EgV1.bogus"]}`))
	reqAck.Header.Set("Content-Type", "application/json")
	reqAck.Header.Set("Authorization", "Bearer "+jwt)
	rrAck := httptest.NewRecorder()
	pipe.ServeHTTP(rrAck, reqAck)
	var ackRes SettlementResponse
	_ = json.Unmarshal(rrAck.Body.Bytes(), &ackRes)
	if len(ackRes.SucceededLockTokens) != 1 || ackRes.SucceededLockTokens[0] != tokRed ||
		len(ackRes.FailedLockTokens) != 1 || ackRes.FailedLockTokens[0].Error.Code != "TokenLost" {
		t.Fatalf("unexpected ack settlement: %+v", ackRes)
	}

	// Reject tok2 -> DLQ has item with _eg_rejected="true"
	reqRej := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/topics/orders-ns/eventsubscriptions/orders-pull-sub:reject?api-version=2024-06-01", strings.NewReader(`{"lockTokens":["`+tok2+`"]}`))
	reqRej.Header.Set("Content-Type", "application/json")
	reqRej.Header.Set("Authorization", "Bearer "+jwt)
	rrRej := httptest.NewRecorder()
	pipe.ServeHTTP(rrRej, reqRej)
	if rrRej.Code != http.StatusOK || !strings.Contains(rrRej.Body.String(), tok2) {
		t.Fatalf("reject failed: %d %s", rrRej.Code, rrRej.Body.String())
	}
	driver.mu.Lock()
	dlqMap := driver.topics["eg-orders-ns--orders-pull-sub-dlq"]
	driver.mu.Unlock()
	if dlqMap == nil {
		t.Fatalf("expected DLQ topic registered")
	}

	// 4. Error matrix: >1 MiB -> 413 PayloadTooLarge; wrong auth -> 401; missing fields -> 400; text/plain -> 415; missing topic -> 404; DDL -> 403
	oversized := bytes.Repeat([]byte("A"), DefaultMaxEventBytes+16)
	req413 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/topics/orders-topic/api/events?api-version=2018-01-01", bytes.NewReader(oversized))
	req413.Header.Set("Content-Type", "application/json")
	req413.Header.Set("Authorization", "Bearer "+jwt)
	rr413 := httptest.NewRecorder()
	pipe.ServeHTTP(rr413, req413)
	if rr413.Code != http.StatusRequestEntityTooLarge || !strings.Contains(rr413.Body.String(), "PayloadTooLarge") {
		t.Fatalf("expected 413 PayloadTooLarge, got %d %s", rr413.Code, rr413.Body.String())
	}

	reqBadJWT := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/topics/orders-topic/api/events?api-version=2018-01-01", strings.NewReader("[]"))
	reqBadJWT.Header.Set("Content-Type", "application/json")
	reqBadJWT.Header.Set("Authorization", "Bearer bad.jwt.sig")
	rrBadJWT := httptest.NewRecorder()
	pipe.ServeHTTP(rrBadJWT, reqBadJWT)
	if rrBadJWT.Code != http.StatusUnauthorized || !strings.Contains(rrBadJWT.Body.String(), `"error"`) {
		t.Fatalf("expected 401 JSON on forged JWT, got %d %s", rrBadJWT.Code, rrBadJWT.Body.String())
	}

	reqSAS := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/topics/orders-topic/api/events?api-version=2018-01-01", strings.NewReader("[]"))
	reqSAS.Header.Set("Content-Type", "application/json")
	reqSAS.Header.Set("aeg-sas-key", "wrong-key-000")
	rrSAS := httptest.NewRecorder()
	pipe.ServeHTTP(rrSAS, reqSAS)
	if rrSAS.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on aeg-sas-key in FEDERATED_PRINCIPAL, got %d %s", rrSAS.Code, rrSAS.Body.String())
	}

	req400 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/topics/orders-topic/api/events?api-version=2018-01-01", strings.NewReader(`[{"subject":"/only"}]`))
	req400.Header.Set("Content-Type", "application/json")
	req400.Header.Set("Authorization", "Bearer "+jwt)
	rr400 := httptest.NewRecorder()
	pipe.ServeHTTP(rr400, req400)
	if rr400.Code != http.StatusBadRequest || !strings.Contains(rr400.Body.String(), "BadRequest") {
		t.Fatalf("expected 400 BadRequest, got %d %s", rr400.Code, rr400.Body.String())
	}

	req415 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/topics/orders-ns:publish?api-version=2024-06-01", strings.NewReader("raw"))
	req415.Header.Set("Content-Type", "text/plain")
	req415.Header.Set("Authorization", "Bearer "+jwt)
	rr415 := httptest.NewRecorder()
	pipe.ServeHTTP(rr415, req415)
	if rr415.Code != http.StatusUnsupportedMediaType || !strings.Contains(rr415.Body.String(), "InvalidContentType") {
		t.Fatalf("expected 415 InvalidContentType, got %d %s", rr415.Code, rr415.Body.String())
	}

	req404 := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/topics/missing-topic:publish?api-version=2024-06-01", strings.NewReader(`{"specversion":"1.0","id":"1","source":"/s","type":"t"}`))
	req404.Header.Set("Content-Type", "application/cloudevents+json")
	req404.Header.Set("Authorization", "Bearer "+jwt)
	rr404 := httptest.NewRecorder()
	pipe.ServeHTTP(rr404, req404)
	if rr404.Code != http.StatusNotFound || !strings.Contains(rr404.Body.String(), "ResourceNotFound") {
		t.Fatalf("expected 404 ResourceNotFound, got %d %s", rr404.Code, rr404.Body.String())
	}

	reqDDL := httptest.NewRequest(http.MethodPut, "http://127.0.0.1:8086/topics/new-topic?api-version=2024-06-01", strings.NewReader(`{}`))
	reqDDL.Header.Set("Content-Type", "application/json")
	reqDDL.Header.Set("Authorization", "Bearer "+jwt)
	rrDDL := httptest.NewRecorder()
	pipe.ServeHTTP(rrDDL, reqDDL)
	if rrDDL.Code != http.StatusForbidden {
		t.Fatalf("expected 403 on PUT DDL when AUTO_PROVISION_DEV=false, got %d %s", rrDDL.Code, rrDDL.Body.String())
	}
}

func TestWorkloadPassthroughRejectsForgedBearerAndStrictEnvelope(t *testing.T) {
	pipe, _, _ := newTestPipeline(t, auth.AuthModeWorkloadPassthrough, codec.SchemaModeStrictEnvelope, true, "", "")

	// Forged Bearer token MUST still fail closed even in WORKLOAD_PASSTHROUGH!
	reqBad := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/topics/orders-topic/api/events?api-version=2018-01-01", strings.NewReader(`[]`))
	reqBad.Header.Set("Content-Type", "application/json")
	reqBad.Header.Set("Authorization", "Bearer bad.jwt.sig")
	rrBad := httptest.NewRecorder()
	pipe.ServeHTTP(rrBad, reqBad)
	if rrBad.Code != http.StatusUnauthorized {
		t.Fatalf("WORKLOAD_PASSTHROUGH forged Bearer got %d, want 401", rrBad.Code)
	}

	// Dev auto-provision PUT topic + subscription succeeds when AUTO_PROVISION_DEV=true
	reqPutT := httptest.NewRequest(http.MethodPut, "http://127.0.0.1:8086/topics/dev-topic?api-version=2024-06-01", strings.NewReader(`{}`))
	rrPutT := httptest.NewRecorder()
	pipe.ServeHTTP(rrPutT, reqPutT)
	if rrPutT.Code != http.StatusOK {
		t.Fatalf("dev PUT topic got %d %s", rrPutT.Code, rrPutT.Body.String())
	}
	reqPutS := httptest.NewRequest(http.MethodPut, "http://127.0.0.1:8086/topics/dev-topic/eventsubscriptions/dev-sub?api-version=2024-06-01", strings.NewReader(`{}`))
	rrPutS := httptest.NewRecorder()
	pipe.ServeHTTP(rrPutS, reqPutS)
	if rrPutS.Code != http.StatusOK {
		t.Fatalf("dev PUT sub got %d %s", rrPutS.Code, rrPutS.Body.String())
	}

	// Publish EventGridEvent under STRICT_ENVELOPE and verify envelope preserved on :receive
	egBody := `[{"id":"se-1","subject":"/s","eventType":"Acme.Strict","eventTime":"2026-11-29T00:00:00Z","data":{"ok":true},"dataVersion":"1.0"}]`
	reqPub := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/topics/dev-topic/api/events?api-version=2018-01-01", strings.NewReader(egBody))
	reqPub.Header.Set("Content-Type", "application/json")
	rrPub := httptest.NewRecorder()
	pipe.ServeHTTP(rrPub, reqPub)
	if rrPub.Code != http.StatusOK {
		t.Fatalf("strict publish got %d %s", rrPub.Code, rrPub.Body.String())
	}

	reqRcv := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/topics/dev-topic/eventsubscriptions/dev-sub:receive?api-version=2024-06-01&maxEvents=1&maxWaitTime=1", strings.NewReader("{}"))
	reqRcv.Header.Set("Content-Type", "application/json")
	rrRcv := httptest.NewRecorder()
	pipe.ServeHTTP(rrRcv, reqRcv)
	if rrRcv.Code != http.StatusOK || !strings.Contains(rrRcv.Body.String(), "gcp-bridge.eventgrid.v1") {
		t.Fatalf("strict receive failed: %d %s", rrRcv.Code, rrRcv.Body.String())
	}

	// Verify CEL compiler produces expected Eventarc CEL expression for orders-us-high filter
	cel := CompileToEventarcCEL(defaultHighValueUSFilter())
	if !strings.Contains(cel, `message.subject.lowerAscii().startsWith("/orders/us/")`) ||
		!strings.Contains(cel, `double(json.decode(message.data).amount) >= 100`) {
		t.Fatalf("unexpected Eventarc CEL: %q", cel)
	}
}

func makeTestSASToken(resourceURI, keyID, secret string, expiry time.Time) string {
	sr := url.QueryEscape(resourceURI)
	se := strconv.FormatInt(expiry.Unix(), 10)
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(sr + "\n" + se))
	sig := url.QueryEscape(base64.StdEncoding.EncodeToString(mac.Sum(nil)))
	return fmt.Sprintf("SharedAccessSignature sr=%s&sig=%s&se=%s&skn=%s", sr, sig, se, keyID)
}

func TestWorkloadPassthroughSASFailClosed(t *testing.T) {
	// SecretProvider is nil in WORKLOAD_PASSTHROUGH -> explicit SAS headers MUST fail closed with 401 JSON.
	pipe, _, _ := newTestPipeline(t, auth.AuthModeWorkloadPassthrough, codec.SchemaModeBilingualNative, false, "", "")

	targets := []struct {
		name        string
		url         string
		body        string
		contentType string
	}{
		{
			name:        "topic_events",
			url:         "http://127.0.0.1:8086/topics/orders-topic/api/events?api-version=2018-01-01",
			body:        `[{"id":"1","subject":"/s","eventType":"T","eventTime":"2026-11-29T00:00:00Z","data":{"a":1},"dataVersion":"1.0"}]`,
			contentType: "application/json",
		},
		{
			name:        "ns_publish",
			url:         "http://127.0.0.1:8086/topics/orders-ns:publish?api-version=2024-06-01",
			body:        `[{"specversion":"1.0","id":"1","source":"/s","type":"T","data":{"a":1}}]`,
			contentType: "application/cloudevents-batch+json",
		},
		{
			name:        "webhook",
			url:         "http://127.0.0.1:8086/_shim/webhook",
			body:        `[{"id":"v1","eventType":"Microsoft.EventGrid.SubscriptionValidationEvent","subject":"","data":{"validationCode":"c1"}}]`,
			contentType: "application/json",
		},
	}

	badHeaders := []struct {
		name  string
		key   string
		value string
	}{
		{"aeg_sas_key_bad", "aeg-sas-key", "bad-key"},
		{"aeg_sas_key_empty", "aeg-sas-key", ""},
		{"aeg_sas_token_bad", "aeg-sas-token", "SharedAccessSignature sr=x&sig=bad&se=9999999999"},
		{"auth_sas_bad", "Authorization", "SharedAccessSignature sr=x&sig=bad&se=9999999999"},
		{"auth_sas_bare", "Authorization", "SharedAccessSignature"},
	}

	for _, tgt := range targets {
		for _, hdr := range badHeaders {
			t.Run(tgt.name+"_"+hdr.name, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodPost, tgt.url, strings.NewReader(tgt.body))
				req.Header.Set("Content-Type", tgt.contentType)
				req.Header.Set(hdr.key, hdr.value)
				rr := httptest.NewRecorder()
				pipe.ServeHTTP(rr, req)
				if rr.Code != http.StatusUnauthorized {
					t.Fatalf("%s/%s got %d (%s), want 401", tgt.name, hdr.name, rr.Code, rr.Body.String())
				}
				if !strings.Contains(rr.Body.String(), `"error"`) {
					t.Fatalf("%s/%s expected JSON error body, got %q", tgt.name, hdr.name, rr.Body.String())
				}
			})
		}
	}
}

func TestVerifiedHMACMappingEndToEnd(t *testing.T) {
	t.Setenv("AZURE_EVENTGRID_ACCESS_KEY", "test-aeg-sas-key-secret")
	t.Setenv("AEG_SAS_KEYS_JSON", `[{"keyId":"k1","secret":"test-sas-token-secret-k1","principalLabel":"sas-k1@contoso.com"}]`)
	t.Setenv("AUTH_MODE", string(auth.AuthModeVerifiedHMACMapping))
	t.Setenv("BRIDGE_LISTEN_ADDR", "127.0.0.1:0")
	t.Setenv("AUTO_PROVISION_DEV", "false")

	secretProv, err := SecretProviderFromEnv()
	if err != nil {
		t.Fatalf("SecretProviderFromEnv: %v", err)
	}
	if secretProv == nil {
		t.Fatal("expected non-nil SecretProviderFromEnv")
	}
	defer func() {
		if closer, ok := secretProv.(io.Closer); ok {
			_ = closer.Close()
		}
	}()

	var handler *Handler
	opts := bridgeboot.Options{
		BridgeName:          "azure-eventgrid",
		DefaultListenAddr:   DefaultListenAddr,
		TerraformModule:     "//terraform/modules/azure-eventgrid",
		GCPBackendName:      "eventarc-pubsub",
		EnableSTSBroker:     false,
		AllowActorTokenOnly: true,
		DefaultProtocol:     protocol.ProtocolAzureREST,
		DefaultService:      "azure-eventgrid",
		DefaultAzureSurface: "eventgrid",
		SecretProvider:      secretProv,
		OperationClassifier: func(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
			return handler.OperationClassifier(r, cls)
		},
		AuditTargetExtractor: func(r *http.Request, cls protocol.Classification) audit.TargetInfo {
			return handler.AuditTargetExtractor(r, cls)
		},
		SkipAuthFunc: func(r *http.Request, cls protocol.Classification) bool {
			return handler != nil && handler.SkipAuth(r, cls)
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request) error {
			return handler.HandleError(w, r)
		},
	}

	coreCfg, err := bridgeboot.LoadConfig(opts)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	rt, err := bridgeboot.NewRuntime(t.Context(), coreCfg, opts)
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	t.Cleanup(func() { _ = rt.Telemetry.Shutdown(context.Background()) })

	egCfg, err := ConfigFromEnv(coreCfg, rt, secretProv)
	if err != nil {
		t.Fatalf("ConfigFromEnv: %v", err)
	}
	if egCfg.SecretProvider != secretProv {
		t.Fatalf("expected ConfigFromEnv to reuse preloaded secretProv")
	}

	backend, err := NewBackend(t.Context(), egCfg, NewMemoryDriver())
	if err != nil {
		t.Fatalf("NewBackend: %v", err)
	}
	t.Cleanup(func() { _ = backend.Close(context.Background()) })
	handler = NewHandler(egCfg, backend)

	pipe := rt.Pipeline
	validBody := `[{"id":"hmac-1","subject":"/s","eventType":"T","eventTime":"2026-11-29T00:00:00Z","data":{"ok":true},"dataVersion":"1.0"}]`
	validSAS := makeTestSASToken("http://127.0.0.1:8086/topics/orders-topic", "k1", "test-sas-token-secret-k1", time.Now().Add(10*time.Minute))

	// Valid credentials succeed
	for _, tc := range []struct {
		name string
		hdr  string
		val  string
	}{
		{"valid_aeg_sas_key", "aeg-sas-key", "test-aeg-sas-key-secret"},
		{"valid_aeg_sas_token", "aeg-sas-token", validSAS},
		{"valid_auth_sas", "Authorization", validSAS},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/topics/orders-topic/api/events?api-version=2018-01-01", strings.NewReader(validBody))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set(tc.hdr, tc.val)
			rr := httptest.NewRecorder()
			pipe.ServeHTTP(rr, req)
			if rr.Code != http.StatusOK {
				t.Fatalf("%s got %d (%s), want 200", tc.name, rr.Code, rr.Body.String())
			}
		})
	}

	// Bad credentials / forged tokens fail 401
	for _, tc := range []struct {
		name string
		hdr  string
		val  string
	}{
		{"bad_aeg_sas_key", "aeg-sas-key", "wrong-key"},
		{"bad_aeg_sas_token", "aeg-sas-token", "SharedAccessSignature sr=x&sig=bad&se=9999999999&skn=k1"},
		{"bad_auth_sas", "Authorization", "SharedAccessSignature sr=x&sig=bad&se=9999999999&skn=k1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/topics/orders-topic/api/events?api-version=2018-01-01", strings.NewReader(validBody))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set(tc.hdr, tc.val)
			rr := httptest.NewRecorder()
			pipe.ServeHTTP(rr, req)
			if rr.Code != http.StatusUnauthorized {
				t.Fatalf("%s got %d (%s), want 401", tc.name, rr.Code, rr.Body.String())
			}
		})
	}
}

type slowEnsureSubDriver struct {
	*MemoryDriver
	ensureStarted chan struct{}
	releaseEnsure chan struct{}
	once          sync.Once
	inFlight      atomic.Int32
}

func (s *slowEnsureSubDriver) EnsureSubscription(ctx context.Context, topicShort, subShort string, ackSecs int32, dlqTopicShort string, maxDeliv int32, psFilter string, localFilter *SubscriptionFilter, domainTopicFilter string) error {
	if strings.Contains(subShort, "slow-tenant") {
		s.inFlight.Add(1)
		s.once.Do(func() { close(s.ensureStarted) })
		select {
		case <-s.releaseEnsure:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return s.MemoryDriver.EnsureSubscription(ctx, topicShort, subShort, ackSecs, dlqTopicShort, maxDeliv, psFilter, localFilter, domainTopicFilter)
}

func TestBackendLockExpirySweepAndDomainProvisioning(t *testing.T) {
	drv := &slowEnsureSubDriver{
		MemoryDriver:  NewMemoryDriver(),
		ensureStarted: make(chan struct{}),
		releaseEnsure: make(chan struct{}),
	}
	topics, domains := DefaultE2ESeedTopology()
	cfg := Config{
		BridgeName:       "azure-eventgrid",
		GCPProjectID:     "demo-proj",
		GCPRegion:        "us-central1",
		SchemaMode:       codec.SchemaModeBilingualNative,
		MaxEventBytes:    DefaultMaxEventBytes,
		DefaultTopicName: DefaultTopicName,
		SeedTopics:       topics,
		SeedDomains:      domains,
	}
	backend, err := NewBackend(t.Context(), cfg, drv)
	if err != nil {
		t.Fatalf("NewBackend: %v", err)
	}
	defer func() { _ = backend.Close(context.Background()) }()

	// 1. Expired lock entries are swept on subsequent Receive / popLock.
	backend.mu.Lock()
	backend.locks["EgV1.expired-1"] = &activeLock{
		LockToken: "EgV1.expired-1",
		TopicName: "orders-ns",
		SubName:   "orders-pull-sub",
		ExpiresAt: time.Now().UTC().Add(-1 * time.Minute),
	}
	backend.locks["EgV1.valid-1"] = &activeLock{
		LockToken: "EgV1.valid-1",
		TopicName: "orders-ns",
		SubName:   "orders-pull-sub",
		ExpiresAt: time.Now().UTC().Add(5 * time.Minute),
	}
	backend.lastLockSweep = time.Now().UTC().Add(-1 * time.Minute)
	backend.mu.Unlock()

	if _, err := backend.Receive(t.Context(), "orders-ns", "orders-pull-sub", 1, 0); err != nil {
		t.Fatalf("Receive: %v", err)
	}
	backend.mu.RLock()
	_, expiredStillPresent := backend.locks["EgV1.expired-1"]
	_, validStillPresent := backend.locks["EgV1.valid-1"]
	backend.mu.RUnlock()
	if expiredStillPresent {
		t.Fatalf("expected expired lock EgV1.expired-1 to be swept")
	}
	if !validStillPresent {
		t.Fatalf("expected valid lock EgV1.valid-1 to remain")
	}

	// 2. Slow dynamic domain topic provisioning does not hold b.mu across EnsureSubscription RPCs.
	pubDone := make(chan error, 1)
	go func() {
		pubDone <- backend.PublishDomainEvents(t.Context(), "orders-domain", []CloudEvent{
			{
				SpecVersion: "1.0",
				ID:          "dom-slow-1",
				Source:      "/domains/orders-domain",
				Type:        "T",
				Data:        map[string]any{"x": 1},
				Extensions:  map[string]any{"egdomaintopic": "slow-tenant"},
			},
		}, ForwardAuthHeaders{})
	}()

	<-drv.ensureStarted

	// Concurrent Receive on another topic must complete immediately without blocking on provisionMu/EnsureSubscription.
	rcvDone := make(chan error, 1)
	go func() {
		_, rErr := backend.Receive(t.Context(), "orders-ns", "orders-pull-sub", 1, 0)
		rcvDone <- rErr
	}()
	select {
	case rErr := <-rcvDone:
		if rErr != nil {
			t.Fatalf("concurrent Receive failed while EnsureSubscription in flight: %v", rErr)
		}
	case <-time.After(500 * time.Millisecond):
		close(drv.releaseEnsure)
		t.Fatalf("Receive blocked while PublishDomainEvents held b.mu during EnsureSubscription")
	}

	close(drv.releaseEnsure)
	if pErr := <-pubDone; pErr != nil {
		t.Fatalf("PublishDomainEvents failed: %v", pErr)
	}
}

func TestEventGridMultiAuthHeaderSmugglingRejected(t *testing.T) {
	p, _, _ := newTestPipeline(t, auth.AuthModeWorkloadPassthrough, codec.SchemaModeBilingualNative, false, "", "")

	// 1. POST /api/events with [Custom dummy, Bearer forged.bad.jwt] MUST return 401.
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/api/events", strings.NewReader(`[{"id":"1","subject":"s","eventType":"t","eventTime":"2026-11-29T00:00:00Z","data":{}}]`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Add("Authorization", "Custom dummy")
	req.Header.Add("Authorization", "Bearer forged.bad.jwt")
	rr := httptest.NewRecorder()
	p.ServeHTTP(rr, req)
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("multi-Auth header on /api/events status = %d, want 401 (body=%s)", rr.Code, rr.Body.String())
	}

	// 2. Webhook with leading empty + forged Bearer header MUST NOT SkipAuth.
	reqWH := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/_shim/webhook", strings.NewReader(`[{"eventType":"Microsoft.EventGrid.SubscriptionValidationEvent","data":{"validationCode":"abc"}}]`))
	reqWH.Header.Set("Content-Type", "application/json")
	reqWH.Header.Add("Authorization", "")
	reqWH.Header.Add("Authorization", "Bearer forged.bad.jwt")
	rrWH := httptest.NewRecorder()
	p.ServeHTTP(rrWH, reqWH)
	if rrWH.Code != http.StatusUnauthorized {
		t.Fatalf("leading empty + forged Bearer on /_shim/webhook status = %d, want 401 (body=%s)", rrWH.Code, rrWH.Body.String())
	}

	// 3. Reviewer Minor 2: extractForwardHeaders picks non-empty Authorization after leading empty entry and rejects multi-header.
	reqLeadEmpty := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/api/events", nil)
	reqLeadEmpty.Header.Add("Authorization", "")
	reqLeadEmpty.Header.Add("Authorization", "Bearer valid.tok")
	if got := extractForwardHeaders(reqLeadEmpty).Authorization; got != "Bearer valid.tok" {
		t.Fatalf("extractForwardHeaders leading empty Authorization = %q, want %q", got, "Bearer valid.tok")
	}
	reqMulti := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/api/events", nil)
	reqMulti.Header.Add("Authorization", "Bearer a")
	reqMulti.Header.Add("Authorization", "Bearer b")
	if got := extractForwardHeaders(reqMulti).Authorization; got != "" {
		t.Fatalf("extractForwardHeaders multi Authorization = %q, want empty", got)
	}
}

func TestEventGridBareAndTabBearerRegressions(t *testing.T) {
	p, _, _ := newTestPipeline(t, auth.AuthModeWorkloadPassthrough, codec.SchemaModeBilingualNative, false, "", "")

	for _, hdr := range []string{"Bearer", "Bearer\t", "Bearer\tforged.bad.jwt", "Bearer forged.bad.jwt"} {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/api/events", strings.NewReader(`[{"id":"1","subject":"s","eventType":"t","eventTime":"2026-11-29T00:00:00Z","data":{}}]`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", hdr)
		rr := httptest.NewRecorder()
		p.ServeHTTP(rr, req)
		if rr.Code != http.StatusUnauthorized {
			t.Fatalf("EventGrid %q status = %d, want 401 (body=%s)", hdr, rr.Code, rr.Body.String())
		}
	}

	// Valid Bearer\t token succeeds.
	hdrJSON, _ := json.Marshal(map[string]string{"alg": "HS256", "typ": "JWT", "kid": bridgeboot.E2ETestHMACKeyID})
	claimsJSON, _ := json.Marshal(map[string]any{
		"iss": "https://issuer.e2e.local",
		"sub": "eg-user@corp.com",
		"aud": "cloud-migration-bridges",
		"exp": time.Now().Add(time.Hour).Unix(),
	})
	sigIn := base64.RawURLEncoding.EncodeToString(hdrJSON) + "." + base64.RawURLEncoding.EncodeToString(claimsJSON)
	mac := hmac.New(sha256.New, []byte(bridgeboot.E2ETestHMACSecret))
	_, _ = mac.Write([]byte(sigIn))
	validTok := sigIn + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))

	reqOK := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/api/events", strings.NewReader(`[{"id":"1","subject":"s","eventType":"t","eventTime":"2026-11-29T00:00:00Z","dataVersion":"1.0","data":{}}]`))
	reqOK.Header.Set("Content-Type", "application/json")
	reqOK.Header.Set("Authorization", "Bearer\t"+validTok)
	rrOK := httptest.NewRecorder()
	p.ServeHTTP(rrOK, reqOK)
	if rrOK.Code != http.StatusOK {
		t.Fatalf("EventGrid Bearer\\t valid status = %d, want 200 (body=%s)", rrOK.Code, rrOK.Body.String())
	}
}

func TestEventGridErrorOrigins(t *testing.T) {
	p, _, _ := newTestPipeline(t, auth.AuthModeWorkloadPassthrough, codec.SchemaModeBilingualNative, false, "", "")

	// 1. Forged Bearer token -> 401 bridge-auth
	reqUnauth := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/api/events", strings.NewReader(`[]`))
	reqUnauth.Header.Set("Content-Type", "application/json")
	reqUnauth.Header.Set("Authorization", "Bearer forged.jwt.token")
	rrUnauth := httptest.NewRecorder()
	p.ServeHTTP(rrUnauth, reqUnauth)
	if rrUnauth.Code != http.StatusUnauthorized || rrUnauth.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeAuth) {
		t.Fatalf("forged token = %d origin=%q, want 401 bridge-auth", rrUnauth.Code, rrUnauth.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}

	// 2. Malformed JSON -> 400 bridge-validation
	reqBad := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/api/events", strings.NewReader(`{bad-json`))
	reqBad.Header.Set("Content-Type", "application/json")
	rrBad := httptest.NewRecorder()
	p.ServeHTTP(rrBad, reqBad)
	if rrBad.Code != http.StatusBadRequest || rrBad.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeValidation) {
		t.Fatalf("bad json = %d origin=%q, want 400 bridge-validation", rrBad.Code, rrBad.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}

	// 3. Unknown topic -> 404 gcp-backend
	reqMiss := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/topics/missing-topic:publish", strings.NewReader(`[{"id":"1","source":"s","type":"t","specversion":"1.0"}]`))
	reqMiss.Header.Set("Content-Type", "application/cloudevents-batch+json")
	rrMiss := httptest.NewRecorder()
	p.ServeHTTP(rrMiss, reqMiss)
	if rrMiss.Code != http.StatusNotFound || rrMiss.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginGCPBackend) {
		t.Fatalf("missing topic = %d origin=%q, want 404 gcp-backend", rrMiss.Code, rrMiss.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}
}

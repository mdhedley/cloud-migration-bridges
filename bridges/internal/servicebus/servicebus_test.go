package servicebus_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/mdhedley/gcp-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/gcp-migration-bridges/bridges/internal/servicebus"
	"github.com/mdhedley/gcp-migration-bridges/bridges/internal/servicebus/amqp"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func makeTestHS256JWT(t *testing.T, subject string) string {
	t.Helper()
	hdrJSON, _ := json.Marshal(map[string]string{
		"alg": "HS256",
		"typ": "JWT",
		"kid": bridgeboot.E2ETestHMACKeyID,
	})
	now := time.Now().Unix()
	claimsJSON, _ := json.Marshal(map[string]any{
		"iss":   "https://issuer.e2e.local",
		"sub":   subject,
		"email": subject,
		"aud":   "gcp-migration-bridges",
		"iat":   now - 10,
		"exp":   now + 3600,
	})
	h := base64.RawURLEncoding.EncodeToString(hdrJSON)
	p := base64.RawURLEncoding.EncodeToString(claimsJSON)
	mac := hmac.New(sha256.New, []byte(bridgeboot.E2ETestHMACSecret))
	_, _ = mac.Write([]byte(h + "." + p))
	sig := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return h + "." + p + "." + sig
}

func newTestPipeline(t *testing.T, autoProvision bool, mockURL string) (*bridgecore.Pipeline, *servicebus.Service, func()) {
	t.Helper()
	t.Setenv("BRIDGE_E2E_TEST_JWT_SECRET", bridgeboot.E2ETestHMACSecret)
	if autoProvision {
		t.Setenv("AUTO_PROVISION_DEV", "true")
	} else {
		t.Setenv("AUTO_PROVISION_DEV", "false")
	}

	var router *servicebus.Router
	opts := bridgeboot.Options{
		BridgeName:        "azure-servicebus-queues",
		DefaultListenAddr: "127.0.0.1:0",
		TerraformModule:   "//terraform/modules/azure-servicebus-queues",
		GCPBackendName:    "pubsub",
		PrimaryEmulator:   gcpclient.ServicePubSub,
		OperationClassifier: func(r *http.Request, cls protocol.Classification) (cpguard.EvalRequest, bool) {
			return router.OperationClassifier(r, cls)
		},
		AuditTargetExtractor: func(r *http.Request, cls protocol.Classification) audit.TargetInfo {
			return router.AuditTargetExtractor(r, cls)
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request) error {
			return router.HandleError(w, r)
		},
	}

	cfg := bridgecore.Config{
		BridgeName:   "azure-servicebus-queues",
		ListenAddr:   "127.0.0.1:0",
		AuthMode:     auth.AuthModeWorkloadPassthrough,
		GCPProjectID: "demo-proj",
		GCPRegion:    "us-central1",
		CPGuard: cpguard.Config{
			AutoProvisionDev: autoProvision,
			TerraformModule:  "//terraform/modules/azure-servicebus-queues",
		},
		Emulators: gcpclient.EmulatorEndpoints{
			MockGCP: mockURL,
		},
	}
	rt, err := bridgeboot.NewRuntime(context.Background(), cfg, opts)
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	sbCfg, err := servicebus.ConfigFromEnv(cfg, rt)
	if err != nil {
		t.Fatalf("ConfigFromEnv: %v", err)
	}
	backend, err := servicebus.NewMemoryDriver(sbCfg)
	if err != nil {
		t.Fatalf("NewMemoryDriver: %v", err)
	}
	svc, err := servicebus.NewService(sbCfg, backend, nil)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	amqpSrv := amqp.NewServer(servicebus.NewAMQPAdapter(svc), sbCfg.MaxSBMessageBytes)
	router = servicebus.NewRouter(svc, amqpSrv)

	cleanup := func() {
		_ = amqpSrv.Close()
		_ = svc.LeaseManager().Shutdown(context.Background())
		_ = svc.Close()
		_ = backend.Close()
		_ = rt.Server.Shutdown(context.Background())
	}
	return rt.Pipeline, svc, cleanup
}

func TestConfigFromEnvEphemeralAMQPPortOnListenOverride(t *testing.T) {
	t.Setenv("BRIDGE_LISTEN_ADDR", "127.0.0.1:18084")
	t.Setenv("AMQP_TCP_ADDR", "")
	cfg := bridgecore.Config{
		BridgeName: "azure-servicebus-queues",
		ListenAddr: "127.0.0.1:18084",
		AuthMode:   auth.AuthModeWorkloadPassthrough,
	}
	sbCfg, err := servicebus.ConfigFromEnv(cfg, nil)
	if err != nil {
		t.Fatalf("ConfigFromEnv: %v", err)
	}
	if sbCfg.AMQPTCPAddr != "127.0.0.1:0" {
		t.Fatalf("expected ephemeral 127.0.0.1:0 when BRIDGE_LISTEN_ADDR overridden, got %q", sbCfg.AMQPTCPAddr)
	}
}

func TestServiceBusRESTLifecycleAndErrorsAndSessions(t *testing.T) {
	mockSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/_debug/faults":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[]`))
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer mockSrv.Close()

	pipe, _, cleanup := newTestPipeline(t, false, mockSrv.URL)
	defer cleanup()
	ts := httptest.NewServer(pipe)
	defer ts.Close()

	// 1. Send + PeekLock + Abandon (DeliveryCount=2) + Complete + Double Complete (410)
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/orders/messages", strings.NewReader("payload-1"))
	req.Header.Set("BrokerProperties", `{"MessageId":"m-1","Label":"created"}`)
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusCreated {
		t.Fatalf("send status=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	resp, err = http.Post(ts.URL+"/orders/messages/head", "", nil)
	if err != nil || resp.StatusCode != http.StatusCreated {
		t.Fatalf("peek1 status=%v err=%v", resp, err)
	}
	var bp1 servicebus.BrokerProperties
	_ = json.Unmarshal([]byte(resp.Header.Get("BrokerProperties")), &bp1)
	_ = resp.Body.Close()
	if bp1.DeliveryCount != 1 || bp1.LockToken == "" {
		t.Fatalf("unexpected bp1: %+v", bp1)
	}

	// Abandon
	abReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/orders/messages/"+jsonNumber(bp1.SequenceNumber)+"/"+bp1.LockToken, nil)
	resp, err = http.DefaultClient.Do(abReq)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("abandon status=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	// Re-receive -> DeliveryCount == 2
	resp, err = http.Post(ts.URL+"/orders/messages/head", "", nil)
	if err != nil || resp.StatusCode != http.StatusCreated {
		t.Fatalf("peek2 status=%v err=%v", resp, err)
	}
	var bp2 servicebus.BrokerProperties
	_ = json.Unmarshal([]byte(resp.Header.Get("BrokerProperties")), &bp2)
	_ = resp.Body.Close()
	if bp2.DeliveryCount != 2 {
		t.Fatalf("expected DeliveryCount=2, got %d", bp2.DeliveryCount)
	}

	// Complete -> 200, Double Complete -> 410 Gone
	compReq, _ := http.NewRequest(http.MethodDelete, ts.URL+"/orders/messages/"+jsonNumber(bp2.SequenceNumber)+"/"+bp2.LockToken, nil)
	resp, _ = http.DefaultClient.Do(compReq)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("complete status=%d", resp.StatusCode)
	}
	_ = resp.Body.Close()

	compReq2, _ := http.NewRequest(http.MethodDelete, ts.URL+"/orders/messages/"+jsonNumber(bp2.SequenceNumber)+"/"+bp2.LockToken, nil)
	resp, _ = http.DefaultClient.Do(compReq2)
	if resp.StatusCode != http.StatusGone {
		t.Fatalf("double complete status=%d, want 410", resp.StatusCode)
	}
	_ = resp.Body.Close()

	// 2. Oversize SB message (> 1 MiB) -> 413
	bigReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/orders/messages", bytes.NewReader(bytes.Repeat([]byte("X"), 1024*1024+16)))
	resp, _ = http.DefaultClient.Do(bigReq)
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversize SB status=%d, want 413", resp.StatusCode)
	}
	_ = resp.Body.Close()

	// 3. Forged JWT -> 401 Unauthorized, Valid HS256 test JWT -> 201 Created
	badAuthReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/orders/messages", strings.NewReader("nope"))
	badAuthReq.Header.Set("Authorization", "Bearer bad.jwt.sig")
	resp, _ = http.DefaultClient.Do(badAuthReq)
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("bad.jwt.sig status=%d, want 401", resp.StatusCode)
	}
	_ = resp.Body.Close()

	goodAuthReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/orders/messages", strings.NewReader("ok"))
	goodAuthReq.Header.Set("Authorization", "Bearer "+makeTestHS256JWT(t, "alice@corp.com"))
	resp, _ = http.DefaultClient.Do(goodAuthReq)
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("valid JWT status=%d, want 201", resp.StatusCode)
	}
	_ = resp.Body.Close()

	// 4. Session lock contention (409) + release + state
	l1, _ := http.NewRequest(http.MethodPost, ts.URL+"/orders-sessions/sessions/s1/lock", nil)
	l1.Header.Set("X-Client-Id", "c1")
	resp, _ = http.DefaultClient.Do(l1)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("session lock c1=%d", resp.StatusCode)
	}
	_ = resp.Body.Close()

	l2, _ := http.NewRequest(http.MethodPost, ts.URL+"/orders-sessions/sessions/s1/lock", nil)
	l2.Header.Set("X-Client-Id", "c2")
	resp, _ = http.DefaultClient.Do(l2)
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("session lock contention c2=%d, want 409", resp.StatusCode)
	}
	_ = resp.Body.Close()

	rel, _ := http.NewRequest(http.MethodDelete, ts.URL+"/orders-sessions/sessions/s1/lock", nil)
	rel.Header.Set("X-Client-Id", "c1")
	resp, _ = http.DefaultClient.Do(rel)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("session unlock=%d", resp.StatusCode)
	}
	_ = resp.Body.Close()

	stPut, _ := http.NewRequest(http.MethodPut, ts.URL+"/orders-sessions/sessions/s1/state", strings.NewReader("step=2"))
	resp, _ = http.DefaultClient.Do(stPut)
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("state put=%d", resp.StatusCode)
	}
	_ = resp.Body.Close()

	// 5. CPGuard AtomPub: existing queue PUT -> 200, missing queue PUT -> 403
	putExist, _ := http.NewRequest(http.MethodPut, ts.URL+"/orders?api-version=2021-05", nil)
	resp, _ = http.DefaultClient.Do(putExist)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("AtomPub PUT existing=%d, want 200", resp.StatusCode)
	}
	_ = resp.Body.Close()

	putMissing, _ := http.NewRequest(http.MethodPut, ts.URL+"/brand-new-queue?api-version=2021-05", nil)
	resp, _ = http.DefaultClient.Do(putMissing)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("AtomPub PUT missing with AUTO_PROVISION_DEV=false=%d, want 403", resp.StatusCode)
	}
	_ = resp.Body.Close()
}

func TestAzureQueueStorageXMLAndFaultInjection(t *testing.T) {
	faultSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/_debug/faults":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[{"code":"UNAVAILABLE","service":"pubsub"}]`))
		case "/_debug/audit-logs":
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer faultSrv.Close()

	// Test Queue Storage without faults first
	pipe, _, cleanup := newTestPipeline(t, false, "")
	defer cleanup()
	ts := httptest.NewServer(pipe)
	defer ts.Close()

	// >64 KiB Queue Storage -> 400 RequestBodyTooLarge
	bigBody := "<QueueMessage><MessageText>" + strings.Repeat("A", 70000) + "</MessageText></QueueMessage>"
	qBigReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/devstoreaccount1/workitems/messages", strings.NewReader(bigBody))
	qBigReq.Header.Set("x-ms-version", "2026-10-06")
	qBigReq.Header.Set("Content-Type", "application/xml")
	resp, _ := http.DefaultClient.Do(qBigReq)
	if resp.StatusCode != http.StatusBadRequest || resp.Header.Get("x-ms-error-code") != "RequestBodyTooLarge" {
		t.Fatalf("expected 400 RequestBodyTooLarge, got %d %q", resp.StatusCode, resp.Header.Get("x-ms-error-code"))
	}
	_ = resp.Body.Close()

	// Missing queue -> 404 QueueNotFound
	missReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/devstoreaccount1/no-such-q/messages", nil)
	missReq.Header.Set("x-ms-version", "2026-10-06")
	resp, _ = http.DefaultClient.Do(missReq)
	if resp.StatusCode != http.StatusNotFound || resp.Header.Get("x-ms-error-code") != "QueueNotFound" {
		t.Fatalf("expected 404 QueueNotFound, got %d %q", resp.StatusCode, resp.Header.Get("x-ms-error-code"))
	}
	_ = resp.Body.Close()

	// Fault injection test -> 503 Service Unavailable
	faultPipe, _, fCleanup := newTestPipeline(t, false, faultSrv.URL)
	defer fCleanup()
	fTS := httptest.NewServer(faultPipe)
	defer fTS.Close()

	fReq, _ := http.NewRequest(http.MethodPost, fTS.URL+"/orders/messages", strings.NewReader("faulted"))
	resp, _ = http.DefaultClient.Do(fReq)
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on injected UNAVAILABLE fault, got %d", resp.StatusCode)
	}
	_ = resp.Body.Close()
}

func TestCorrelationAndSQLFilters(t *testing.T) {
	cf := &servicebus.CorrelationFilter{
		Subject: "OrderCreated",
		Properties: map[string]any{
			"region": "eu",
		},
	}
	compiled := servicebus.CompileCorrelationFilter(cf)
	if compiled != `attributes._sb_subject = "OrderCreated" AND attributes.region = "eu"` {
		t.Fatalf("unexpected compiled correlation filter: %q", compiled)
	}

	msg := servicebus.Message{
		Properties: servicebus.BrokerProperties{Label: "OrderCreated"},
		AppProperties: map[string]any{
			"region": "eu",
			"total":  750.0,
		},
	}
	if !servicebus.MatchesRule(servicebus.RuleMeta{FilterType: servicebus.RuleFilterCorrelation, Correlation: cf}, msg) {
		t.Fatal("expected CorrelationFilter to match")
	}
	if !servicebus.MatchesRule(servicebus.RuleMeta{FilterType: servicebus.RuleFilterSql, SqlFilter: "total >= 500 AND region IN ('us', 'eu')"}, msg) {
		t.Fatal("expected SqlFilter to match")
	}
}

func jsonNumber(n int64) string {
	b, _ := json.Marshal(n)
	return string(b)
}

func TestAtomPubFaultInjectionAndTopicPut(t *testing.T) {
	// 1. Fault injection on all AtomPub GET branches (ListQueues, ListTopics, GetSubscription, GetQueue, GetTopic)
	faultSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/_debug/faults" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[{"code":"UNAVAILABLE","service":"pubsub"}]`))
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer faultSrv.Close()

	fPipe, _, fCleanup := newTestPipeline(t, false, faultSrv.URL)
	defer fCleanup()
	fTS := httptest.NewServer(fPipe)
	defer fTS.Close()

	for _, path := range []string{
		"/$Resources/Queues?api-version=2021-05",
		"/$Resources/Topics?api-version=2021-05",
		"/order-events/Subscriptions/all?api-version=2021-05",
		"/orders?api-version=2021-05",
		"/order-events?api-version=2021-05",
	} {
		resp, err := http.Get(fTS.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("GET %s with injected UNAVAILABLE fault = %d, want 503", path, resp.StatusCode)
		}
	}

	// 2. AtomPub PUT /{topic} with TopicDescription:
	//    - AUTO_PROVISION_DEV=false: existing topic -> 200 TopicDescription; missing topic -> 403
	pipeFalse, svcFalse, cFalse := newTestPipeline(t, false, "")
	defer cFalse()
	tsFalse := httptest.NewServer(pipeFalse)
	defer tsFalse.Close()

	topicBody := `<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml"><TopicDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"/></content></entry>`
	reqExist, _ := http.NewRequest(http.MethodPut, tsFalse.URL+"/order-events?api-version=2021-05", strings.NewReader(topicBody))
	resp, err := http.DefaultClient.Do(reqExist)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), "TopicDescription") {
		t.Fatalf("PUT existing topic=%d body=%s", resp.StatusCode, string(raw))
	}
	if svcFalse.Backend().QueueExists(context.Background(), "order-events") {
		t.Fatal("order-events should remain a topic, not a queue")
	}

	reqMiss, _ := http.NewRequest(http.MethodPut, tsFalse.URL+"/new-topic?api-version=2021-05", strings.NewReader(topicBody))
	resp, _ = http.DefaultClient.Do(reqMiss)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("PUT missing topic under AUTO_PROVISION_DEV=false = %d, want 403", resp.StatusCode)
	}

	//    - AUTO_PROVISION_DEV=true: missing topic -> creates Topic (200 TopicDescription, NOT Queue)
	pipeTrue, svcTrue, cTrue := newTestPipeline(t, true, "")
	defer cTrue()
	tsTrue := httptest.NewServer(pipeTrue)
	defer tsTrue.Close()

	reqCreate, _ := http.NewRequest(http.MethodPut, tsTrue.URL+"/new-topic?api-version=2021-05", strings.NewReader(topicBody))
	resp, err = http.DefaultClient.Do(reqCreate)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), "TopicDescription") {
		t.Fatalf("PUT new topic under AUTO_PROVISION_DEV=true = %d body=%s", resp.StatusCode, string(raw))
	}
	if !svcTrue.Backend().TopicExists(context.Background(), "new-topic") || svcTrue.Backend().QueueExists(context.Background(), "new-topic") {
		t.Fatal("expected new-topic to be created as Topic, not Queue")
	}
}

func TestQueueStorageUpdateMessage64KiBAndPayloadRedelivery(t *testing.T) {
	pipe, _, cleanup := newTestPipeline(t, false, "")
	defer cleanup()
	ts := httptest.NewServer(pipe)
	defer ts.Close()

	// 1. Enqueue message
	postReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/devstoreaccount1/workitems/messages", strings.NewReader("<QueueMessage><MessageText>v1-payload</MessageText></QueueMessage>"))
	postReq.Header.Set("x-ms-version", "2026-10-06")
	postReq.Header.Set("Content-Type", "application/xml")
	resp, err := http.DefaultClient.Do(postReq)
	if err != nil || resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST status=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	// 2. Dequeue message
	getReq, _ := http.NewRequest(http.MethodGet, ts.URL+"/devstoreaccount1/workitems/messages?numofmessages=1&visibilitytimeout=30", nil)
	getReq.Header.Set("x-ms-version", "2026-10-06")
	resp, err = http.DefaultClient.Do(getReq)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET status=%v err=%v", resp, err)
	}
	rawXML, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	var list struct {
		Msgs []struct {
			MessageId   string `xml:"MessageId"`
			PopReceipt  string `xml:"PopReceipt"`
			MessageText string `xml:"MessageText"`
		} `xml:"QueueMessage"`
	}
	if err := xml.Unmarshal(rawXML, &list); err != nil || len(list.Msgs) != 1 {
		t.Fatalf("unmarshal GET XML: %v raw=%s", err, string(rawXML))
	}
	msgID := list.Msgs[0].MessageId
	pop1 := list.Msgs[0].PopReceipt

	// 3. Oversize PUT > 64 KiB -> 400 RequestBodyTooLarge (and does NOT consume pop1)
	bigPutBody := "<QueueMessage><MessageText>" + strings.Repeat("Z", 70000) + "</MessageText></QueueMessage>"
	bigPut, _ := http.NewRequest(http.MethodPut, ts.URL+"/devstoreaccount1/workitems/messages/"+msgID+"?popreceipt="+url.QueryEscape(pop1)+"&visibilitytimeout=30", strings.NewReader(bigPutBody))
	bigPut.Header.Set("x-ms-version", "2026-10-06")
	resp, _ = http.DefaultClient.Do(bigPut)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest || resp.Header.Get("x-ms-error-code") != "RequestBodyTooLarge" {
		t.Fatalf("oversize PUT status=%d code=%q, want 400 RequestBodyTooLarge", resp.StatusCode, resp.Header.Get("x-ms-error-code"))
	}

	// 4. Valid PUT updating MessageText + visibilitytimeout=0 -> redelivery returns updated MessageText
	updPut, _ := http.NewRequest(http.MethodPut, ts.URL+"/devstoreaccount1/workitems/messages/"+msgID+"?popreceipt="+url.QueryEscape(pop1)+"&visibilitytimeout=0", strings.NewReader("<QueueMessage><MessageText>v2-updated</MessageText></QueueMessage>"))
	updPut.Header.Set("x-ms-version", "2026-10-06")
	resp, _ = http.DefaultClient.Do(updPut)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("valid PUT status=%d, want 204", resp.StatusCode)
	}

	getReq2, _ := http.NewRequest(http.MethodGet, ts.URL+"/devstoreaccount1/workitems/messages?numofmessages=1&visibilitytimeout=30", nil)
	getReq2.Header.Set("x-ms-version", "2026-10-06")
	resp, err = http.DefaultClient.Do(getReq2)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET #2 status=%v err=%v", resp, err)
	}
	rawXML2, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	var list2 struct {
		Msgs []struct {
			MessageText string `xml:"MessageText"`
		} `xml:"QueueMessage"`
	}
	if err := xml.Unmarshal(rawXML2, &list2); err != nil || len(list2.Msgs) != 1 {
		t.Fatalf("unmarshal GET #2 XML: %v raw=%s", err, string(rawXML2))
	}
	if list2.Msgs[0].MessageText != "v2-updated" {
		t.Fatalf("redelivered MessageText=%q, want %q", list2.Msgs[0].MessageText, "v2-updated")
	}
}

func TestSecretProviderFromEnvAndFailClosed(t *testing.T) {
	t.Setenv("SERVICEBUS_SHARED_ACCESS_KEY_NAME", "RootManageSharedAccessKey")
	t.Setenv("SERVICEBUS_SHARED_ACCESS_KEY", "my-env-sas-secret-key")
	cfg := bridgecore.Config{
		BridgeName: "azure-servicebus-queues",
		ListenAddr: "127.0.0.1:8084",
		AuthMode:   auth.AuthModeVerifiedHMACMapping,
	}
	sbCfg, err := servicebus.ConfigFromEnv(cfg, nil)
	if err != nil {
		t.Fatalf("ConfigFromEnv: %v", err)
	}
	if sbCfg.SecretProvider == nil {
		t.Fatal("expected SecretProvider to be wired from SERVICEBUS_SHARED_ACCESS_KEY")
	}
	rec, err := sbCfg.SecretProvider.LookupKey(context.Background(), "RootManageSharedAccessKey")
	if err != nil || string(rec.Secret) != "my-env-sas-secret-key" {
		t.Fatalf("LookupKey failed: rec=%v err=%v", rec, err)
	}
	if c, ok := sbCfg.SecretProvider.(io.Closer); ok {
		_ = c.Close()
	}

	// Nil SecretProvider in VERIFIED_HMAC_MAPPING must fail closed even with "sig="
	nilSvc, err := servicebus.NewService(servicebus.Config{
		BridgeName: "azure-servicebus-queues",
		AuthMode:   auth.AuthModeVerifiedHMACMapping,
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer nilSvc.LeaseManager().Shutdown(context.Background())
	defer nilSvc.Close()
	if err := nilSvc.VerifyCBSToken(context.Background(), protocol.AMQPCBSTypeSASToken, "orders", "SharedAccessSignature sr=orders&sig=fake&se=4102444800"); err == nil {
		t.Fatal("expected VerifyCBSToken to fail closed when SecretProvider is nil")
	}
}

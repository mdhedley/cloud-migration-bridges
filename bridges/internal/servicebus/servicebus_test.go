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

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/servicebus"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/servicebus/amqp"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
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
		"aud":   "cloud-migration-bridges",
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

type failingSBManagementBackend struct {
	servicebus.ServiceBusBackend
	err error
}

func (f *failingSBManagementBackend) PeekMessages(context.Context, servicebus.SubTarget, int64, int) ([]servicebus.Message, error) {
	return nil, f.err
}

func (f *failingSBManagementBackend) RenewSessionLock(context.Context, string, string, string, time.Duration) (servicebus.SessionLockInfo, error) {
	return servicebus.SessionLockInfo{}, f.err
}

func (f *failingSBManagementBackend) GetSessionState(context.Context, string, string) ([]byte, error) {
	return nil, f.err
}

func (f *failingSBManagementBackend) SetSessionState(context.Context, string, string, []byte) error {
	return f.err
}

func (f *failingSBManagementBackend) GetRules(context.Context, string, string) ([]servicebus.RuleMeta, error) {
	return nil, f.err
}

func (f *failingSBManagementBackend) AddRule(context.Context, string, string, servicebus.RuleMeta) error {
	return f.err
}

func (f *failingSBManagementBackend) RemoveRule(context.Context, string, string, string) error {
	return f.err
}

func TestServiceBusMultiAuthAndManagementErrorSanitization(t *testing.T) {
	p, _, cleanup := newTestPipeline(t, false, "")
	defer cleanup()

	// 1. Multi-header Authorization smuggling MUST return 401.
	reqDual := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8084/e2e-orders/messages", strings.NewReader(`hello`))
	reqDual.Header.Set("Content-Type", "text/plain")
	reqDual.Header.Add("Authorization", "Custom dummy")
	reqDual.Header.Add("Authorization", "Bearer forged.bad.jwt")
	rrDual := httptest.NewRecorder()
	p.ServeHTTP(rrDual, reqDual)
	if rrDual.Code != http.StatusUnauthorized {
		t.Fatalf("multi-Auth header status = %d, want 401 (body=%s)", rrDual.Code, rrDual.Body.String())
	}

	// 2. $management ops MUST sanitize raw rpc error and goroutine stack traces.
	rawLeakErr := &failingErr{msg: "rpc error: code = Unavailable desc = upstream firestore /secret/path failed\ngoroutine 12 [running]:\nruntime/debug.Stack()"}
	mem, err := servicebus.NewMemoryDriver(servicebus.Config{BridgeName: "azure-servicebus-queues"})
	if err != nil {
		t.Fatal(err)
	}
	defer mem.Close()
	failSvc, err := servicebus.NewService(servicebus.Config{BridgeName: "azure-servicebus-queues"}, &failingSBManagementBackend{
		ServiceBusBackend: mem,
		err:               rawLeakErr,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer failSvc.LeaseManager().Shutdown(context.Background())
	defer failSvc.Close()

	ops := []struct {
		op   string
		body map[string]any
	}{
		{protocol.AMQPOpPeekMessage, map[string]any{}},
		{protocol.AMQPOpRenewSessionLock, map[string]any{"session-id": "s1"}},
		{protocol.AMQPOpGetSessionState, map[string]any{"session-id": "s1"}},
		{protocol.AMQPOpSetSessionState, map[string]any{"session-id": "s1", "session-state": "e30="}},
		{protocol.AMQPOpGetRules, map[string]any{}},
		{protocol.AMQPOpAddRule, map[string]any{"rule-name": "r1"}},
		{protocol.AMQPOpRemoveRule, map[string]any{"rule-name": "r1"}},
		{protocol.AMQPOpUpdateDisposition, map[string]any{"disposition-status": "completed", "lock-tokens": []any{"missing-lock"}}},
	}
	for _, tc := range ops {
		res := failSvc.ExecuteManagement(context.Background(), "e2e-orders", tc.op, tc.body, "owner-1")
		if strings.Contains(res.StatusDescription, "rpc error:") || strings.Contains(res.StatusDescription, "goroutine ") {
			t.Fatalf("op %s leaked raw error/stack trace in StatusDescription: %q", tc.op, res.StatusDescription)
		}
	}
}

type failingErr struct{ msg string }

func (e *failingErr) Error() string { return e.msg }

func TestServiceBusBareAndTabBearerRegressions(t *testing.T) {
	// 1. JWKSVerifier == nil in WORKLOAD_PASSTHROUGH: bare "Bearer", "Bearer\t", and "Bearer\tforged" MUST fail closed (401).
	pNil, _, cleanupNil := newTestPipeline(t, false, "")
	defer cleanupNil()

	for _, hdr := range []string{"Bearer", "Bearer\t", "Bearer\tforged.bad.jwt", "Bearer forged.bad.jwt"} {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8084/e2e-orders/messages", strings.NewReader(`hello`))
		req.Header.Set("Content-Type", "text/plain")
		req.Header.Set("Authorization", hdr)
		rr := httptest.NewRecorder()
		pNil.ServeHTTP(rr, req)
		if rr.Code != http.StatusUnauthorized {
			t.Fatalf("nil JWKSVerifier %q status = %d, want 401 (body=%s)", hdr, rr.Code, rr.Body.String())
		}
	}

	// Unauthenticated request in WORKLOAD_PASSTHROUGH still succeeds (201).
	reqAnon := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8084/e2e-orders/messages", strings.NewReader(`hello`))
	reqAnon.Header.Set("Content-Type", "text/plain")
	rrAnon := httptest.NewRecorder()
	pNil.ServeHTTP(rrAnon, reqAnon)
	if rrAnon.Code != http.StatusCreated {
		t.Fatalf("unauthenticated status = %d, want 201", rrAnon.Code)
	}

	// 2. JWKSVerifier != nil in WORKLOAD_PASSTHROUGH: bare/tab-forged fail closed (401), valid Bearer\t succeeds (201).
	mockSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/_debug/faults" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[]`))
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer mockSrv.Close()

	pJWKS, _, cleanupJWKS := newTestPipeline(t, false, mockSrv.URL)
	defer cleanupJWKS()

	for _, hdr := range []string{"Bearer", "Bearer\t", "Bearer\tforged.bad.jwt", "Bearer forged.bad.jwt"} {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8084/e2e-orders/messages", strings.NewReader(`hello`))
		req.Header.Set("Content-Type", "text/plain")
		req.Header.Set("Authorization", hdr)
		rr := httptest.NewRecorder()
		pJWKS.ServeHTTP(rr, req)
		if rr.Code != http.StatusUnauthorized {
			t.Fatalf("JWKS %q status = %d, want 401 (body=%s)", hdr, rr.Code, rr.Body.String())
		}
	}

	validTok := makeTestHS256JWT(t, "sb-user@corp.com")
	for _, hdr := range []string{"Bearer " + validTok, "Bearer\t" + validTok} {
		reqOK := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8084/e2e-orders/messages", strings.NewReader(`hello`))
		reqOK.Header.Set("Content-Type", "text/plain")
		reqOK.Header.Set("Authorization", hdr)
		rrOK := httptest.NewRecorder()
		pJWKS.ServeHTTP(rrOK, reqOK)
		if rrOK.Code != http.StatusCreated {
			t.Fatalf("JWKS valid %q status = %d, want 201 (body=%s)", hdr[:8], rrOK.Code, rrOK.Body.String())
		}
	}
}

func TestSQLFilterLikeSemanticsAndLinearLatency(t *testing.T) {
	cases := []struct {
		name    string
		subject string
		pattern string
		want    bool
	}{
		{"exact_match", "order-created", "order-created", true},
		{"exact_mismatch", "order-created", "order-updated", false},
		{"empty_both", "", "", true},
		{"empty_vs_pct", "", "%", true},
		{"empty_vs_multi_pct", "", "%%%", true},
		{"empty_vs_underscore", "", "_", false},
		{"prefix", "order-123", "order-%", true},
		{"suffix", "order-123", "%-123", true},
		{"infix", "my-order-123", "%order%", true},
		{"single_char_underscore", "abc", "a_c", true},
		{"single_char_underscore_miss", "ac", "a_c", false},
		{"combined_pct_underscore", "hello_world", "%_o_l%", true},
		{"combined_pct_underscore_miss", "ab", "%__b", false},
		{"multi_pct_match", "xxa11b22cyy", "%a%b%c%", true},
		{"multi_pct_miss", "xxa11b22", "%a%b%c%", false},
		{"unicode_underscore_match", "café", "caf_", true},
		{"unicode_underscore_miss", "café", "caf__", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			msg := servicebus.Message{
				AppProperties: map[string]any{"s": tc.subject},
			}
			rule := servicebus.RuleMeta{
				Name:       "r1",
				FilterType: servicebus.RuleFilterSql,
				SqlFilter:  "s LIKE '" + tc.pattern + "'",
			}
			if got := servicebus.MatchesRule(rule, msg); got != tc.want {
				t.Fatalf("MatchesRule(%q LIKE %q) = %v, want %v", tc.subject, tc.pattern, got, tc.want)
			}
		})
	}

	// Adversarial wildcard patterns with 25+ '%' wildcards MUST evaluate in sub-ms (well under 50ms).
	longA := strings.Repeat("a", 100)
	advCases := []struct {
		name    string
		pattern string
		want    bool
	}{
		{"25_consecutive_pct_mismatch", strings.Repeat("%", 25) + "X", false},
		{"25_interleaved_pct_mismatch", strings.Repeat("%a", 25) + "%X", false},
		{"25_interleaved_pct_match", strings.Repeat("%a", 25) + "%", true},
		{"50_underscores_pct_mismatch", strings.Repeat("_", 50) + "%X", false},
	}
	for _, tc := range advCases {
		t.Run(tc.name, func(t *testing.T) {
			msg := servicebus.Message{
				Properties: servicebus.BrokerProperties{Subject: longA},
			}
			rule := servicebus.RuleMeta{
				Name:       "adv",
				FilterType: servicebus.RuleFilterSql,
				SqlFilter:  "sys.Subject LIKE '" + tc.pattern + "'",
			}
			start := time.Now()
			got := servicebus.MatchesRule(rule, msg)
			elapsed := time.Since(start)
			if got != tc.want {
				t.Fatalf("MatchesRule adversarial %s = %v, want %v", tc.name, got, tc.want)
			}
			if elapsed > 50*time.Millisecond {
				t.Fatalf("MatchesRule adversarial %s took %v, expected < 50ms", tc.name, elapsed)
			}
		})
	}
}

func TestServiceBusHTTPLikeDoSRegression(t *testing.T) {
	pipe, _, cleanup := newTestPipeline(t, true, "")
	defer cleanup()
	ts := httptest.NewServer(pipe)
	defer ts.Close()

	// Update $Default rule on seeded topic subscription order-events/Subscriptions/all via $management HTTP.
	pat := strings.Repeat("%", 25) + "X"
	addRuleBody, _ := json.Marshal(map[string]any{
		"operation":      protocol.AMQPOpAddRule,
		"rule-name":      "$Default",
		"sql-expression": "sys.Subject LIKE '" + pat + "'",
	})
	mgmtReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/order-events/Subscriptions/all/$management", bytes.NewReader(addRuleBody))
	mgmtReq.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(mgmtReq)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("$management AddRule status=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	// Publish non-matching message with 100 'a's — MUST complete well under 50ms (no backtracking DoS).
	bpJSON, _ := json.Marshal(map[string]string{"Subject": strings.Repeat("a", 100)})
	pubReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/order-events/messages", strings.NewReader("no-match"))
	pubReq.Header.Set("BrokerProperties", string(bpJSON))
	start := time.Now()
	resp, err = http.DefaultClient.Do(pubReq)
	elapsed := time.Since(start)
	if err != nil || resp.StatusCode != http.StatusCreated {
		t.Fatalf("publish non-matching status=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()
	if elapsed > 50*time.Millisecond {
		t.Fatalf("HTTP publish with 25-wildcard SQL LIKE took %v, expected < 50ms", elapsed)
	}

	// Non-matching message MUST be filtered out (204 No Content on receive).
	rxMiss, err := http.Post(ts.URL+"/order-events/Subscriptions/all/messages/head", "", nil)
	if err != nil || rxMiss.StatusCode != http.StatusNoContent {
		t.Fatalf("expected 204 for filtered message, got %v err=%v", rxMiss, err)
	}
	_ = rxMiss.Body.Close()

	// Publish matching message ending in 'X' -> MUST match and be delivered.
	bpMatchJSON, _ := json.Marshal(map[string]string{"Subject": strings.Repeat("a", 20) + "X"})
	pubMatchReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/order-events/messages", strings.NewReader("matched-payload"))
	pubMatchReq.Header.Set("BrokerProperties", string(bpMatchJSON))
	resp, err = http.DefaultClient.Do(pubMatchReq)
	if err != nil || resp.StatusCode != http.StatusCreated {
		t.Fatalf("publish matching status=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	rxHit, err := http.Post(ts.URL+"/order-events/Subscriptions/all/messages/head", "", nil)
	if err != nil || rxHit.StatusCode != http.StatusCreated {
		t.Fatalf("expected 201 for matching message, got %v err=%v", rxHit, err)
	}
	hitBody, _ := io.ReadAll(rxHit.Body)
	_ = rxHit.Body.Close()
	if string(hitBody) != "matched-payload" {
		t.Fatalf("received body = %q, want matched-payload", string(hitBody))
	}
}

func TestVerifyCBSTokenPrincipalSASUnderJWTType(t *testing.T) {
	sas := "SharedAccessSignature sr=sb%3A%2F%2Flocalhost%2Forders&sig=ZmFrZXNpZw%3D%3D&se=4102444800&skn=RootManageSharedAccessKey"

	// 1. WORKLOAD_PASSTHROUGH accepts valid SAS sent with type="jwt" (Python azure-servicebus 7.15.0),
	//    while still rejecting missing sig= and forged JWT strings.
	wtSvc, err := servicebus.NewService(servicebus.Config{
		BridgeName: "azure-servicebus-queues",
		AuthMode:   auth.AuthModeWorkloadPassthrough,
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer wtSvc.LeaseManager().Shutdown(context.Background())
	defer wtSvc.Close()

	p, err := wtSvc.VerifyCBSTokenPrincipal(context.Background(), protocol.AMQPCBSTypeJWT, "orders", sas)
	if err != nil || p == nil || p.AuthMode != auth.AuthModeWorkloadPassthrough {
		t.Fatalf("WORKLOAD_PASSTHROUGH type=jwt SAS failed: p=%v err=%v", p, err)
	}
	if err := wtSvc.VerifyCBSToken(context.Background(), protocol.AMQPCBSTypeJWT, "orders", "SharedAccessSignature sr=orders&se=4102444800"); err == nil {
		t.Fatal("expected missing sig= in SharedAccessSignature to be rejected")
	}
	if err := wtSvc.VerifyCBSToken(context.Background(), protocol.AMQPCBSTypeJWT, "orders", "bad.jwt.sig"); err == nil {
		t.Fatal("expected forged JWT with nil JWKSVerifier to fail closed")
	}

	// 2. FEDERATED_PRINCIPAL rejects SAS even when sent with type="jwt".
	fedSvc, err := servicebus.NewService(servicebus.Config{
		BridgeName: "azure-servicebus-queues",
		AuthMode:   auth.AuthModeFederatedPrincipal,
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer fedSvc.LeaseManager().Shutdown(context.Background())
	defer fedSvc.Close()

	if err := fedSvc.VerifyCBSToken(context.Background(), protocol.AMQPCBSTypeJWT, "orders", sas); err == nil {
		t.Fatal("expected FEDERATED_PRINCIPAL to reject SAS token under type=jwt")
	}

	// 3. VERIFIED_HMAC_MAPPING fails closed without SecretProvider, and enforces HMAC signature when configured.
	hmacNilSvc, err := servicebus.NewService(servicebus.Config{
		BridgeName: "azure-servicebus-queues",
		AuthMode:   auth.AuthModeVerifiedHMACMapping,
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer hmacNilSvc.LeaseManager().Shutdown(context.Background())
	defer hmacNilSvc.Close()

	if err := hmacNilSvc.VerifyCBSToken(context.Background(), protocol.AMQPCBSTypeJWT, "orders", sas); err == nil {
		t.Fatal("expected VERIFIED_HMAC_MAPPING with nil SecretProvider to fail closed")
	}

	secrets := auth.NewStaticSecretProvider(&auth.HMACKeyRecord{
		KeyID:          "RootManageSharedAccessKey",
		Secret:         []byte("super-secret-sas-signing-key-32b"),
		Cloud:          auth.CloudAzure,
		PrincipalLabel: "sas-py@contoso.com",
	})
	defer secrets.Close()
	hmacSvc, err := servicebus.NewService(servicebus.Config{
		BridgeName:     "azure-servicebus-queues",
		AuthMode:       auth.AuthModeVerifiedHMACMapping,
		SecretProvider: secrets,
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer hmacSvc.LeaseManager().Shutdown(context.Background())
	defer hmacSvc.Close()

	if err := hmacSvc.VerifyCBSToken(context.Background(), protocol.AMQPCBSTypeJWT, "orders", sas); err == nil {
		t.Fatal("expected VERIFIED_HMAC_MAPPING to reject invalid SAS signature under type=jwt")
	}
}

func TestParseEntityTargetStripsSchemeAuthority(t *testing.T) {
	cases := []struct {
		name     string
		raw      string
		entity   string
		qOrTopic string
		sub      string
		isTopic  bool
		isDLQ    bool
	}{
		{
			name:     "python_amqps_queue",
			raw:      "amqps://127.0.0.1:5672/canary-python",
			entity:   "canary-python",
			qOrTopic: "canary-python",
		},
		{
			name:     "amqp_queue_trailing_slash",
			raw:      "amqp://localhost:5672/orders/",
			entity:   "orders",
			qOrTopic: "orders",
		},
		{
			name:     "sb_topic_subscription",
			raw:      "sb://ns.servicebus.windows.net/order-events/Subscriptions/all",
			entity:   "order-events/Subscriptions/all",
			qOrTopic: "order-events",
			sub:      "all",
			isTopic:  true,
		},
		{
			name:     "amqps_topic_subscription_dlq",
			raw:      "amqps://127.0.0.1:15672/order-events/Subscriptions/all/$DeadLetterQueue",
			entity:   "order-events/Subscriptions/all",
			qOrTopic: "order-events",
			sub:      "all",
			isTopic:  true,
			isDLQ:    true,
		},
		{
			name:     "plain_queue_dlq",
			raw:      "/orders/$DeadLetterQueue",
			entity:   "orders",
			qOrTopic: "orders",
			isDLQ:    true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := servicebus.ParseEntityTarget(tc.raw)
			if got.Entity != tc.entity || got.QueueOrTopic != tc.qOrTopic || got.Subscription != tc.sub ||
				got.IsTopic != tc.isTopic || got.IsDLQ != tc.isDLQ {
				t.Fatalf("ParseEntityTarget(%q) = %+v, want entity=%q qOrTopic=%q sub=%q isTopic=%v isDLQ=%v",
					tc.raw, got, tc.entity, tc.qOrTopic, tc.sub, tc.isTopic, tc.isDLQ)
			}
		})
	}
}

func TestServiceBusAndQueueStorageErrorOrigins(t *testing.T) {
	p, _, cleanup := newTestPipeline(t, false, "")
	defer cleanup()

	// 1. Forged Bearer JWT -> 401 with X-Bridge-Error-Origin: bridge-auth
	reqUnauth := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8084/orders/messages", strings.NewReader("hi"))
	reqUnauth.Header.Set("Authorization", "Bearer forged.jwt.token")
	rrUnauth := httptest.NewRecorder()
	p.ServeHTTP(rrUnauth, reqUnauth)
	if rrUnauth.Code != http.StatusUnauthorized || rrUnauth.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeAuth) {
		t.Fatalf("forged JWT = %d origin=%q, want 401 bridge-auth", rrUnauth.Code, rrUnauth.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}

	// 2. Missing Service Bus queue -> 404 with X-Bridge-Error-Origin: gcp-backend
	reqMiss := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8084/missing-queue/messages", strings.NewReader("hi"))
	rrMiss := httptest.NewRecorder()
	p.ServeHTTP(rrMiss, reqMiss)
	if rrMiss.Code != http.StatusNotFound || rrMiss.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginGCPBackend) {
		t.Fatalf("missing queue = %d origin=%q, want 404 gcp-backend", rrMiss.Code, rrMiss.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}

	// 3. Azure Queue Storage missing queue -> 404 with X-Bridge-Error-Origin: gcp-backend
	reqQ := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8084/devstoreaccount1/missing-storage-q/messages", strings.NewReader("<QueueMessage><MessageText>aGk=</MessageText></QueueMessage>"))
	reqQ.Header.Set("x-ms-version", "2023-11-03")
	rrQ := httptest.NewRecorder()
	p.ServeHTTP(rrQ, reqQ)
	if rrQ.Code != http.StatusNotFound || rrQ.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginGCPBackend) {
		t.Fatalf("missing storage queue = %d origin=%q, want 404 gcp-backend", rrQ.Code, rrQ.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}
}

func TestServiceBusAtomPubRulesCRUD(t *testing.T) {
	pipe, _, cleanup := newTestPipeline(t, true, "")
	defer cleanup()
	ts := httptest.NewServer(pipe)
	defer ts.Close()

	// 1. List rules on seeded subscription order-events/Subscriptions/all
	listRes, err := http.Get(ts.URL + "/order-events/Subscriptions/all/Rules?api-version=2021-05")
	if err != nil {
		t.Fatal(err)
	}
	listBody, _ := io.ReadAll(listRes.Body)
	_ = listRes.Body.Close()
	if listRes.StatusCode != http.StatusOK || !strings.Contains(string(listBody), "$Default") {
		t.Fatalf("AtomPub GET Rules = %d body=%s", listRes.StatusCode, string(listBody))
	}

	// 2. GET $Default rule directly
	defRes, err := http.Get(ts.URL + "/order-events/Subscriptions/all/Rules/$Default?api-version=2021-05")
	if err != nil {
		t.Fatal(err)
	}
	defBody, _ := io.ReadAll(defRes.Body)
	_ = defRes.Body.Close()
	if defRes.StatusCode != http.StatusOK || !strings.Contains(string(defBody), "RuleDescription") {
		t.Fatalf("AtomPub GET $Default = %d body=%s", defRes.StatusCode, string(defBody))
	}

	// 3. PUT SqlFilter rule
	putXML := `<?xml version="1.0" encoding="utf-8"?><entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml"><RuleDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect" xmlns:i="http://www.w3.org/2001/XMLSchema-instance"><Filter i:type="SqlFilter"><SqlExpression>priority = 'high'</SqlExpression></Filter><Name>high-prio</Name></RuleDescription></content></entry>`
	putReq, _ := http.NewRequest(http.MethodPut, ts.URL+"/order-events/Subscriptions/all/Rules/high-prio?api-version=2021-05", strings.NewReader(putXML))
	putReq.Header.Set("Content-Type", "application/atom+xml;type=entry;charset=utf-8")
	putRes, err := http.DefaultClient.Do(putReq)
	if err != nil {
		t.Fatal(err)
	}
	putBody, _ := io.ReadAll(putRes.Body)
	_ = putRes.Body.Close()
	if putRes.StatusCode != http.StatusOK || !strings.Contains(string(putBody), "priority = &#39;high&#39;") && !strings.Contains(string(putBody), "priority = 'high'") {
		t.Fatalf("AtomPub PUT Rule = %d body=%s", putRes.StatusCode, string(putBody))
	}

	// 4. DELETE custom rule denied with 403 bridge-cpguard when ALLOW_DESTRUCTIVE_DEV=false
	delReq, _ := http.NewRequest(http.MethodDelete, ts.URL+"/order-events/Subscriptions/all/Rules/high-prio?api-version=2021-05", nil)
	delRes, err := http.DefaultClient.Do(delReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = delRes.Body.Close()
	if delRes.StatusCode != http.StatusForbidden || delRes.Header.Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeCPGuard) {
		t.Fatalf("AtomPub DELETE Rule without ALLOW_DESTRUCTIVE_DEV = %d origin=%q, want 403 bridge-cpguard", delRes.StatusCode, delRes.Header.Get(errmap.HeaderBridgeErrorOrigin))
	}

	// 5. DELETE via Router directly removes custom rule and subsequent GET returns 404
	_, svcDel, cleanupDel := newTestPipeline(t, true, "")
	defer cleanupDel()
	rtDel := servicebus.NewRouter(svcDel, nil)
	tsDel := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = rtDel.HandleError(w, r)
	}))
	defer tsDel.Close()

	putReq2, _ := http.NewRequest(http.MethodPut, tsDel.URL+"/order-events/Subscriptions/all/Rules/high-prio?api-version=2021-05", strings.NewReader(putXML))
	putReq2.Header.Set("Content-Type", "application/atom+xml;type=entry;charset=utf-8")
	putRes2, err := http.DefaultClient.Do(putReq2)
	if err != nil {
		t.Fatal(err)
	}
	_ = putRes2.Body.Close()
	if putRes2.StatusCode != http.StatusOK {
		t.Fatalf("AtomPub PUT Rule (tsDel) = %d", putRes2.StatusCode)
	}

	delReq2, _ := http.NewRequest(http.MethodDelete, tsDel.URL+"/order-events/Subscriptions/all/Rules/high-prio?api-version=2021-05", nil)
	delRes2, err := http.DefaultClient.Do(delReq2)
	if err != nil {
		t.Fatal(err)
	}
	_ = delRes2.Body.Close()
	if delRes2.StatusCode != http.StatusOK {
		t.Fatalf("AtomPub DELETE Rule = %d", delRes2.StatusCode)
	}
	missRes, err := http.Get(tsDel.URL + "/order-events/Subscriptions/all/Rules/high-prio?api-version=2021-05")
	if err != nil {
		t.Fatal(err)
	}
	_ = missRes.Body.Close()
	if missRes.StatusCode != http.StatusNotFound {
		t.Fatalf("AtomPub GET deleted rule = %d, want 404", missRes.StatusCode)
	}
}

func TestServiceBusRESTPreservesLowercaseCustomAttributes(t *testing.T) {
	pipe, svc, cleanup := newTestPipeline(t, false, "")
	defer cleanup()
	ts := httptest.NewServer(pipe)
	defer ts.Close()

	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/orders/messages", strings.NewReader(`{"ok":true}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("native_custom", `"sb1-test"`)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("send POST: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("send status = %d, want 201", resp.StatusCode)
	}

	entries, err := svc.ReceivePeekLock(context.Background(), "orders", 1, "", time.Second, "")
	if err != nil || len(entries) != 1 {
		t.Fatalf("ReceivePeekLock entries=%d err=%v", len(entries), err)
	}
	appProps := entries[0].Message.AppProperties
	if appProps["native_custom"] != "sb1-test" {
		t.Fatalf("AppProperties[\"native_custom\"] = %#v, want \"sb1-test\" (all=%#v)", appProps["native_custom"], appProps)
	}
	if _, canonical := appProps["Native_custom"]; canonical {
		t.Fatalf("unexpected canonicalized key \"Native_custom\" in AppProperties: %#v", appProps)
	}
}

func TestServiceBusRESTStripsProxyForwardedHeaders(t *testing.T) {
	pipe, svc, cleanup := newTestPipeline(t, false, "")
	defer cleanup()
	ts := httptest.NewServer(pipe)
	defer ts.Close()

	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/orders/messages", strings.NewReader(`{"ok":true}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Bridge-Forwarded-Host", "127.0.0.1:18084")
	req.Header.Set("X-Bridge-Forwarded-Proto", "http")
	req.Header.Set("X-Order-Priority", "42")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("send POST: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("send status = %d body=%s, want 201", resp.StatusCode, string(body))
	}

	entries, err := svc.ReceivePeekLock(context.Background(), "orders", 1, "", time.Second, "")
	if err != nil || len(entries) != 1 {
		t.Fatalf("ReceivePeekLock entries=%d err=%v", len(entries), err)
	}
	appProps := entries[0].Message.AppProperties
	if _, found := appProps["x-bridge-forwarded-host"]; found {
		t.Fatalf("expected x-bridge-forwarded-host to be stripped, got %#v", appProps)
	}
	if _, found := appProps["x-bridge-forwarded-proto"]; found {
		t.Fatalf("expected x-bridge-forwarded-proto to be stripped, got %#v", appProps)
	}
	if appProps["x-order-priority"] != float64(42) {
		t.Fatalf("expected x-order-priority=42 preserved, got %#v", appProps)
	}
}

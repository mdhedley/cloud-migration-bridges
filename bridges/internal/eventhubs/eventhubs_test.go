package eventhubs_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/eventhubs"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/eventhubs/amqp"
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

func newTestPipeline(t *testing.T, authMode auth.AuthMode, autoProvision bool, mockURL string) (*bridgecore.Pipeline, *eventhubs.Service, func()) {
	t.Helper()
	t.Setenv("BRIDGE_E2E_TEST_JWT_SECRET", bridgeboot.E2ETestHMACSecret)
	if autoProvision {
		t.Setenv("AUTO_PROVISION_DEV", "true")
	} else {
		t.Setenv("AUTO_PROVISION_DEV", "false")
	}

	var router *eventhubs.Router
	opts := bridgeboot.Options{
		BridgeName:          "azure-eventhubs",
		DefaultListenAddr:   "127.0.0.1:0",
		TerraformModule:     "//terraform/modules/azure-eventhubs",
		GCPBackendName:      "pubsub",
		PrimaryEmulator:     gcpclient.ServicePubSub,
		DefaultProtocol:     protocol.ProtocolAzureREST,
		DefaultService:      "azure-eventhubs",
		DefaultAzureSurface: "eventhubs",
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
		BridgeName:   "azure-eventhubs",
		ListenAddr:   "127.0.0.1:0",
		AuthMode:     authMode,
		GCPProjectID: "demo-proj",
		GCPRegion:    "us-central1",
		CPGuard: cpguard.Config{
			AutoProvisionDev: autoProvision,
			TerraformModule:  "//terraform/modules/azure-eventhubs",
		},
		Emulators: gcpclient.EmulatorEndpoints{
			MockGCP: mockURL,
		},
	}
	rt, err := bridgeboot.NewRuntime(context.Background(), cfg, opts)
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}
	ehCfg, err := eventhubs.ConfigFromEnv(cfg, rt, nil)
	if err != nil {
		t.Fatalf("ConfigFromEnv: %v", err)
	}
	metrics := eventhubs.RegisterEventHubsMetrics(rt.Telemetry.Metrics.Registry())
	backend := eventhubs.NewMemoryDriver(ehCfg, metrics)
	svc, err := eventhubs.NewService(ehCfg, backend, metrics)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	amqpSrv := amqp.NewServer(eventhubs.NewAMQPAdapter(svc), ehCfg.MaxMessageBytes)
	router = eventhubs.NewRouter(svc, amqpSrv)

	cleanup := func() {
		_ = amqpSrv.Close()
		_ = svc.Close()
		_ = backend.Close()
		_ = rt.Server.Shutdown(context.Background())
	}
	return rt.Pipeline, svc, cleanup
}

func TestConfigFromEnvEphemeralAMQPPortOnListenOverride(t *testing.T) {
	t.Setenv("BRIDGE_LISTEN_ADDR", "127.0.0.1:18088")
	t.Setenv("AMQP_TCP_ADDR", "")
	cfg := bridgecore.Config{
		BridgeName: "azure-eventhubs",
		ListenAddr: "127.0.0.1:18088",
		AuthMode:   auth.AuthModeWorkloadPassthrough,
	}
	ehCfg, err := eventhubs.ConfigFromEnv(cfg, nil, nil)
	if err != nil {
		t.Fatalf("ConfigFromEnv: %v", err)
	}
	if ehCfg.AMQPTCPAddr != "127.0.0.1:0" {
		t.Fatalf("expected 127.0.0.1:0 when BRIDGE_LISTEN_ADDR overridden, got %q", ehCfg.AMQPTCPAddr)
	}
}

func TestSelectorParseAndMatch(t *testing.T) {
	now := time.UnixMilli(1764266000000).UTC()
	ev := eventhubs.EventData{
		SequenceNumber:  1000,
		Offset:          eventhubs.FormatOffset(1000),
		EnqueuedTimeUTC: now,
	}

	sEarliest, err := eventhubs.ParseSelector("amqp.annotation.x-opt-offset > '-1'")
	if err != nil || sEarliest.Kind != eventhubs.SelectorEarliest || !sEarliest.Matches(ev) {
		t.Fatalf("earliest selector failed: %+v err=%v", sEarliest, err)
	}

	sOffInc, err := eventhubs.ParseSelector("amqp.annotation.x-opt-offset >= '" + ev.Offset + "'")
	if err != nil || !sOffInc.Matches(ev) {
		t.Fatalf("offset >= failed: %+v err=%v", sOffInc, err)
	}

	sOffExc, err := eventhubs.ParseSelector("amqp.annotation.x-opt-offset > '" + ev.Offset + "'")
	if err != nil || sOffExc.Matches(ev) {
		t.Fatalf("offset > should exclude equal offset")
	}

	sEnq, err := eventhubs.ParseSelector("amqp.annotation.x-opt-enqueued-time >= 1764266000000")
	if err != nil || !sEnq.Matches(ev) {
		t.Fatalf("enqueued-time >= failed: %+v err=%v", sEnq, err)
	}

	if _, err := eventhubs.ParseSelector("invalid = 1"); err == nil {
		t.Fatalf("expected error on unsupported selector")
	}
}

func TestRESTPublishValidationAdminAndAudit(t *testing.T) {
	var auditMu sync.Mutex
	var auditLogs []string

	mockSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/_debug/faults":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[]`))
		case "/_debug/audit-logs":
			raw, _ := io.ReadAll(r.Body)
			auditMu.Lock()
			auditLogs = append(auditLogs, string(raw))
			auditMu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer mockSrv.Close()

	pipe, _, cleanup := newTestPipeline(t, auth.AuthModeWorkloadPassthrough, false, mockSrv.URL)
	defer cleanup()
	ts := httptest.NewServer(pipe)
	defer ts.Close()

	// 1. Single event publish -> 201
	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/e2e-eh/messages?timeout=60&api-version=2014-01", strings.NewReader(`{"temp":72.4}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("BrokerProperties", `{"PartitionKey":"sensor-1"}`)
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusCreated {
		t.Fatalf("single publish status=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	// 2. Batch servicebus.json publish -> 201
	batchBody := `[{"Body":"{\"n\":1}","UserProperties":{"k":"v1"}},{"Body":"{\"n\":2}"}]`
	reqBatch, _ := http.NewRequest(http.MethodPost, ts.URL+"/e2e-eh/messages?api-version=2014-01", strings.NewReader(batchBody))
	reqBatch.Header.Set("Content-Type", "application/vnd.microsoft.servicebus.json")
	resp, err = http.DefaultClient.Do(reqBatch)
	if err != nil || resp.StatusCode != http.StatusCreated {
		t.Fatalf("batch publish status=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	// 3. Oversized >1 MiB -> 413
	reqBig, _ := http.NewRequest(http.MethodPost, ts.URL+"/e2e-eh/messages?api-version=2014-01", bytes.NewReader(bytes.Repeat([]byte("A"), 1048576+64)))
	resp, err = http.DefaultClient.Do(reqBig)
	if err != nil || resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversize status=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	// 4. Invalid partition -> 400
	for _, pid := range []string{"999", "-1"} {
		reqPart, _ := http.NewRequest(http.MethodPost, ts.URL+"/e2e-eh/partitions/"+pid+"/messages?api-version=2014-01", strings.NewReader("bad"))
		resp, err = http.DefaultClient.Do(reqPart)
		if err != nil || (resp.StatusCode != http.StatusBadRequest && resp.StatusCode != http.StatusNotFound) {
			t.Fatalf("bad partition %s status=%v err=%v", pid, resp, err)
		}
		_ = resp.Body.Close()
	}

	// 5. Missing hub -> 404
	reqNF, _ := http.NewRequest(http.MethodPost, ts.URL+"/no-such-hub/messages?api-version=2014-01", strings.NewReader("nope"))
	resp, err = http.DefaultClient.Do(reqNF)
	if err != nil || resp.StatusCode != http.StatusNotFound {
		t.Fatalf("missing hub status=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	// 6. Forged Bearer JWT -> 401 even under WORKLOAD_PASSTHROUGH
	reqBadJWT, _ := http.NewRequest(http.MethodPost, ts.URL+"/e2e-eh/messages?api-version=2014-01", strings.NewReader("nope"))
	reqBadJWT.Header.Set("Authorization", "Bearer bad.jwt.sig")
	resp, err = http.DefaultClient.Do(reqBadJWT)
	if err != nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("forged JWT status=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	// 7. Admin DDL under AUTO_PROVISION_DEV=false: idempotent PUT existing -> 200, missing -> 403, DELETE -> 403
	putExist, _ := http.NewRequest(http.MethodPut, ts.URL+"/e2e-eh?api-version=2014-01", nil)
	resp, err = http.DefaultClient.Do(putExist)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("idempotent PUT existing status=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	putNew, _ := http.NewRequest(http.MethodPut, ts.URL+"/new-hub?api-version=2014-01", nil)
	resp, err = http.DefaultClient.Do(putNew)
	if err != nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("PUT new under AUTO_PROVISION_DEV=false status=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	delReq, _ := http.NewRequest(http.MethodDelete, ts.URL+"/e2e-eh?api-version=2014-01", nil)
	resp, err = http.DefaultClient.Do(delReq)
	if err != nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("DELETE under AUTO_PROVISION_DEV=false status=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	auditMu.Lock()
	joined := strings.Join(auditLogs, "\n")
	auditMu.Unlock()
	if !strings.Contains(joined, "e2e-eh") {
		t.Fatalf("expected audit logs emitted to mockgcp, got: %s", joined)
	}
}

func TestFederatedPrincipalFailClosedAndConcurrentPublish(t *testing.T) {
	var auditMu sync.Mutex
	var auditLogs []string

	mockSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/_debug/faults":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[]`))
		case "/v1/token":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"access_token":"fed-gcp-tok","token_type":"Bearer","expires_in":3600}`))
		case "/_debug/audit-logs":
			raw, _ := io.ReadAll(r.Body)
			auditMu.Lock()
			auditLogs = append(auditLogs, string(raw))
			auditMu.Unlock()
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer mockSrv.Close()

	pipe, svc, cleanup := newTestPipeline(t, auth.AuthModeFederatedPrincipal, true, mockSrv.URL)
	defer cleanup()
	ts := httptest.NewServer(pipe)
	defer ts.Close()

	// Unauthenticated request in FEDERATED_PRINCIPAL -> fail closed (401/403)
	unauthReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/e2e-eh/messages?api-version=2014-01", strings.NewReader("hi"))
	resp, err := http.DefaultClient.Do(unauthReq)
	if err != nil || (resp.StatusCode != http.StatusUnauthorized && resp.StatusCode != http.StatusForbidden) {
		t.Fatalf("unauthenticated FEDERATED_PRINCIPAL status=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	// Forged Bearer JWT in FEDERATED_PRINCIPAL -> 401
	badReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/e2e-eh/messages?api-version=2014-01", strings.NewReader("hi"))
	badReq.Header.Set("Authorization", "Bearer bad.jwt.sig")
	resp, err = http.DefaultClient.Do(badReq)
	if err != nil || resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("forged Bearer FEDERATED_PRINCIPAL status=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	// Valid JWT -> 201 + audit principal
	jwt := makeTestHS256JWT(t, "eh-federated@corp.com")
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			req, _ := http.NewRequest(http.MethodPost, ts.URL+"/e2e-eh/partitions/0/messages?api-version=2014-01", strings.NewReader("concurrent"))
			req.Header.Set("Authorization", "Bearer "+jwt)
			r, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Errorf("concurrent req %d err=%v", idx, err)
				return
			}
			_ = r.Body.Close()
			if r.StatusCode != http.StatusCreated {
				t.Errorf("concurrent req %d status=%d", idx, r.StatusCode)
			}
		}(i)
	}
	wg.Wait()

	info, err := svc.Backend().GetPartitionRuntimeInfo(context.Background(), "e2e-eh", "0")
	if err != nil || info.IsEmpty || info.LastEnqueuedSequenceNumber <= 0 {
		t.Fatalf("unexpected partition info: %+v err=%v", info, err)
	}

	auditMu.Lock()
	joined := strings.Join(auditLogs, "\n")
	auditMu.Unlock()
	if !strings.Contains(joined, "eh-federated@corp.com") {
		t.Fatalf("expected federated principal in audit logs, got: %s", joined)
	}
}

func TestMemoryDriverLatestSameMillisecondAndMetadataClone(t *testing.T) {
	now := time.Date(2026, 11, 29, 12, 0, 0, 500_100_000, time.UTC)
	var clockMu sync.Mutex
	curTime := now

	cfg := eventhubs.Config{
		BridgeName:      "azure-eventhubs",
		GCPProjectID:    "demo-proj",
		GCPRegion:       "us-central1",
		MaxMessageBytes: 1 << 20,
		SeedHubs:        eventhubs.DefaultE2ESeedTopology(4),
	}
	mem := eventhubs.NewMemoryDriver(cfg, nil)
	defer mem.Close()
	mem.SetClock(func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return curTime
	})

	ctx := context.Background()
	for trial := 0; trial < 100; trial++ {
		linkID := fmt.Sprintf("latest-link-%d", trial)
		if _, err := mem.PublishBatch(ctx, "e2e-eh", "0", []eventhubs.EventData{{Body: []byte("pre-attach")}}); err != nil {
			t.Fatalf("trial %d pre-attach publish: %v", trial, err)
		}
		sel, err := eventhubs.ParseSelector("amqp.annotation.x-opt-offset > '@latest'")
		if err != nil {
			t.Fatalf("ParseSelector: %v", err)
		}
		if err := mem.OpenReceiver(ctx, linkID, "e2e-eh", "$Default", "0", sel); err != nil {
			t.Fatalf("trial %d OpenReceiver: %v", trial, err)
		}

		// Publish within the same millisecond (100us later).
		clockMu.Lock()
		curTime = curTime.Add(100 * time.Microsecond)
		clockMu.Unlock()
		if _, err := mem.PublishBatch(ctx, "e2e-eh", "0", []eventhubs.EventData{{Body: []byte(fmt.Sprintf("post-%d", trial))}}); err != nil {
			t.Fatalf("trial %d post-attach publish: %v", trial, err)
		}

		got, err := mem.ReceiveEvents(ctx, linkID, "e2e-eh", "$Default", "0", 10, 0)
		if err != nil {
			t.Fatalf("trial %d ReceiveEvents: %v", trial, err)
		}
		if len(got) != 1 || string(got[0].Body) != fmt.Sprintf("post-%d", trial) {
			t.Fatalf("trial %d expected [post-%d], got %+v", trial, trial, got)
		}
		mem.CloseReceiver(ctx, linkID)
		clockMu.Lock()
		curTime = curTime.Add(2 * time.Millisecond)
		clockMu.Unlock()
	}

	// Verify EnsureHub/GetHub/ListHubs return cloned slices isolated from EnsureConsumerGroup mutations.
	metaEnsure, err := mem.EnsureHub(ctx, eventhubs.EventHubSeed{Name: "clone-hub", PartitionCount: 2})
	if err != nil {
		t.Fatalf("EnsureHub: %v", err)
	}
	metaGet, ok := mem.GetHub(ctx, "clone-hub")
	if !ok {
		t.Fatalf("GetHub missing clone-hub")
	}
	listBefore := mem.ListHubs(ctx)

	if err := mem.EnsureConsumerGroup(ctx, "clone-hub", "analytics-extra"); err != nil {
		t.Fatalf("EnsureConsumerGroup: %v", err)
	}
	metaEnsure.PartitionIDs[0] = "mutated"
	metaGet.ConsumerGroups[0] = "mutated-cg"

	metaAfter, ok := mem.GetHub(ctx, "clone-hub")
	if !ok {
		t.Fatalf("GetHub missing clone-hub after mutation")
	}
	if metaAfter.PartitionIDs[0] != "0" || metaAfter.ConsumerGroups[0] != "$Default" {
		t.Fatalf("GetHub/EnsureHub leaked internal slices: %+v", metaAfter)
	}
	for _, item := range listBefore {
		if item.Name == "clone-hub" && len(item.ConsumerGroups) != 1 {
			t.Fatalf("ListHubs slice aliased with EnsureConsumerGroup: %+v", item.ConsumerGroups)
		}
	}
}

func TestConfigFromEnvEventHubsJSONAndCamelCase(t *testing.T) {
	t.Setenv("BRIDGE_SEED_E2E_TOPOLOGY", "false")
	t.Setenv("EVENT_HUBS_JSON", `[{"name":"orders","partitionCount":6,"retentionHours":48,"consumerGroups":["$Default","billing"]}]`)
	cfg := bridgecore.Config{
		BridgeName: "azure-eventhubs",
		ListenAddr: "127.0.0.1:8088",
		AuthMode:   auth.AuthModeWorkloadPassthrough,
	}
	ehCfg, err := eventhubs.ConfigFromEnv(cfg, nil, nil)
	if err != nil {
		t.Fatalf("ConfigFromEnv: %v", err)
	}
	if len(ehCfg.SeedHubs) != 1 {
		t.Fatalf("expected 1 hub from EVENT_HUBS_JSON, got %+v", ehCfg.SeedHubs)
	}
	got := ehCfg.SeedHubs[0]
	if got.Name != "orders" || got.PartitionCount != 6 || got.RetentionDays != 2 || len(got.ConsumerGroups) != 2 || got.ConsumerGroups[1] != "billing" {
		t.Fatalf("unexpected decoded SeedHub: %+v", got)
	}
}

type mockPubSubServer struct {
	pubsubpb.UnimplementedPublisherServer
	pubsubpb.UnimplementedSubscriberServer

	mu            sync.Mutex
	topics        map[string]*pubsubpb.Topic
	subs          map[string]*mockSubState
	nextMsgID     int
	nextAckSeq    int
	createTopicEr error
	deleteTopicEr error
	deleteSubEr   error
	seekEr        error
	pullEr        error
}

type mockSubState struct {
	sub      *pubsubpb.Subscription
	messages []*pubsubpb.PubsubMessage
	cursor   int
	acked    map[string]int
}

func newMockPubSubServer() *mockPubSubServer {
	return &mockPubSubServer{
		topics: make(map[string]*pubsubpb.Topic),
		subs:   make(map[string]*mockSubState),
	}
}

func (m *mockPubSubServer) CreateTopic(_ context.Context, req *pubsubpb.Topic) (*pubsubpb.Topic, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.createTopicEr != nil {
		return nil, m.createTopicEr
	}
	if _, ok := m.topics[req.Name]; ok {
		return nil, status.Error(codes.AlreadyExists, "topic exists")
	}
	m.topics[req.Name] = req
	return req, nil
}

func (m *mockPubSubServer) DeleteTopic(_ context.Context, req *pubsubpb.DeleteTopicRequest) (*emptypb.Empty, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.deleteTopicEr != nil {
		return nil, m.deleteTopicEr
	}
	if _, ok := m.topics[req.Topic]; !ok {
		return nil, status.Error(codes.NotFound, "topic not found")
	}
	delete(m.topics, req.Topic)
	return &emptypb.Empty{}, nil
}

func (m *mockPubSubServer) Publish(_ context.Context, req *pubsubpb.PublishRequest) (*pubsubpb.PublishResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.topics[req.Topic]; !ok {
		return nil, status.Error(codes.NotFound, "topic not found")
	}
	ids := make([]string, 0, len(req.Messages))
	for _, msg := range req.Messages {
		m.nextMsgID++
		id := strconv.Itoa(m.nextMsgID)
		cp := &pubsubpb.PubsubMessage{
			Data:        append([]byte(nil), msg.Data...),
			Attributes:  make(map[string]string, len(msg.Attributes)),
			MessageId:   id,
			OrderingKey: msg.OrderingKey,
			PublishTime: timestamppb.New(time.Now().UTC()),
		}
		for k, v := range msg.Attributes {
			cp.Attributes[k] = v
		}
		ids = append(ids, id)
		for _, st := range m.subs {
			if st.sub.Topic == req.Topic {
				partFilter := fmt.Sprintf(`attributes._eh_part = %q`, cp.Attributes["_eh_part"])
				if st.sub.Filter == "" || st.sub.Filter == partFilter {
					st.messages = append(st.messages, cp)
				}
			}
		}
	}
	return &pubsubpb.PublishResponse{MessageIds: ids}, nil
}

func (m *mockPubSubServer) CreateSubscription(_ context.Context, req *pubsubpb.Subscription) (*pubsubpb.Subscription, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.subs[req.Name]; ok {
		return nil, status.Error(codes.AlreadyExists, "sub exists")
	}
	m.subs[req.Name] = &mockSubState{sub: req, acked: make(map[string]int)}
	return req, nil
}

func (m *mockPubSubServer) DeleteSubscription(_ context.Context, req *pubsubpb.DeleteSubscriptionRequest) (*emptypb.Empty, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.deleteSubEr != nil {
		return nil, m.deleteSubEr
	}
	if _, ok := m.subs[req.Subscription]; !ok {
		return nil, status.Error(codes.NotFound, "sub not found")
	}
	delete(m.subs, req.Subscription)
	return &emptypb.Empty{}, nil
}

func (m *mockPubSubServer) Seek(_ context.Context, req *pubsubpb.SeekRequest) (*pubsubpb.SeekResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.seekEr != nil {
		return nil, m.seekEr
	}
	st, ok := m.subs[req.Subscription]
	if !ok {
		return nil, status.Error(codes.NotFound, "sub not found")
	}
	target := req.GetTime().AsTime()
	st.cursor = len(st.messages)
	for i, msg := range st.messages {
		if !msg.PublishTime.AsTime().Before(target) {
			st.cursor = i
			break
		}
	}
	return &pubsubpb.SeekResponse{}, nil
}

func (m *mockPubSubServer) Pull(_ context.Context, req *pubsubpb.PullRequest) (*pubsubpb.PullResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.pullEr != nil {
		return nil, m.pullEr
	}
	st, ok := m.subs[req.Subscription]
	if !ok {
		return nil, status.Error(codes.NotFound, "sub not found")
	}
	max := int(req.MaxMessages)
	if max <= 0 {
		max = 1
	}
	var out []*pubsubpb.ReceivedMessage
	for st.cursor < len(st.messages) && len(out) < max {
		idx := st.cursor
		st.cursor++
		m.nextAckSeq++
		ackID := fmt.Sprintf("ack-%d", m.nextAckSeq)
		st.acked[ackID] = idx
		out = append(out, &pubsubpb.ReceivedMessage{
			AckId:   ackID,
			Message: st.messages[idx],
		})
	}
	return &pubsubpb.PullResponse{ReceivedMessages: out}, nil
}

func (m *mockPubSubServer) Acknowledge(_ context.Context, req *pubsubpb.AcknowledgeRequest) (*emptypb.Empty, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st, ok := m.subs[req.Subscription]
	if !ok {
		return nil, status.Error(codes.NotFound, "sub not found")
	}
	for _, id := range req.AckIds {
		delete(st.acked, id)
	}
	return &emptypb.Empty{}, nil
}

func TestPubSubDriverErrorsNotFoundAndFilteredPullDedup(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	mockPS := newMockPubSubServer()
	gs := grpc.NewServer()
	pubsubpb.RegisterPublisherServer(gs, mockPS)
	pubsubpb.RegisterSubscriberServer(gs, mockPS)
	go func() { _ = gs.Serve(ln) }()
	defer gs.Stop()

	cfg := eventhubs.Config{
		BridgeName:         "azure-eventhubs",
		GCPProjectID:       "proj-test",
		GCPRegion:          "us-central1",
		MaxMessageBytes:    1 << 20,
		PubSubEmulatorHost: ln.Addr().String(),
		SeedHubs:           eventhubs.DefaultE2ESeedTopology(4),
	}
	ctx := context.Background()
	drv, err := eventhubs.NewPubSubDriver(ctx, cfg, nil)
	if err != nil {
		t.Fatalf("NewPubSubDriver: %v", err)
	}
	defer drv.Close()

	// 1. Filtered Pull dedup: publish dup-check-0, dup-check-1, dup-check-2 to partition 0.
	seqs, err := drv.PublishBatch(ctx, "e2e-eh", "0", []eventhubs.EventData{
		{Body: []byte("dup-check-0")},
		{Body: []byte("dup-check-1")},
		{Body: []byte("dup-check-2")},
	})
	if err != nil || len(seqs) != 3 {
		t.Fatalf("PublishBatch err=%v seqs=%v", err, seqs)
	}
	sel, err := eventhubs.ParseSelector(fmt.Sprintf("amqp.annotation.x-opt-sequence-number > %d", seqs[0]))
	if err != nil {
		t.Fatalf("ParseSelector: %v", err)
	}
	if err := drv.OpenReceiver(ctx, "rx-dedup", "e2e-eh", "analytics", "0", sel); err != nil {
		t.Fatalf("OpenReceiver: %v", err)
	}
	ev1, err := drv.ReceiveEvents(ctx, "rx-dedup", "e2e-eh", "analytics", "0", 1, 200*time.Millisecond)
	if err != nil || len(ev1) != 1 {
		t.Fatalf("first ReceiveEvents err=%v len=%d", err, len(ev1))
	}
	ev2, err := drv.ReceiveEvents(ctx, "rx-dedup", "e2e-eh", "analytics", "0", 1, 200*time.Millisecond)
	if err != nil || len(ev2) != 1 {
		t.Fatalf("second ReceiveEvents err=%v len=%d", err, len(ev2))
	}
	gotBodies := []string{string(ev1[0].Body), string(ev2[0].Body)}
	if gotBodies[0] != "dup-check-1" || gotBodies[1] != "dup-check-2" {
		t.Fatalf("expected [dup-check-1 dup-check-2], got %v", gotBodies)
	}

	// 2. ReceiveEvents surfaces codes.NotFound (does NOT fall back to d.mem).
	mockPS.mu.Lock()
	mockPS.pullEr = status.Error(codes.NotFound, "missing sub")
	mockPS.mu.Unlock()
	if _, err := drv.ReceiveEvents(ctx, "rx-dedup", "e2e-eh", "analytics", "0", 1, 0); status.Code(err) != codes.NotFound {
		t.Fatalf("expected codes.NotFound from ReceiveEvents, got %v", err)
	}
	mockPS.mu.Lock()
	mockPS.pullEr = nil
	mockPS.mu.Unlock()

	// 3. OpenReceiver surfaces Seek errors and cleans up receiver.
	mockPS.mu.Lock()
	mockPS.seekEr = status.Error(codes.PermissionDenied, "seek denied")
	mockPS.mu.Unlock()
	if err := drv.OpenReceiver(ctx, "rx-seek-fail", "e2e-eh", "analytics", "0", sel); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected codes.PermissionDenied from OpenReceiver Seek, got %v", err)
	}
	mockPS.mu.Lock()
	mockPS.seekEr = nil
	mockPS.mu.Unlock()

	// 3b. Emulator Seek codes.Unimplemented falls back cleanly to historical replay in ReceiveEvents.
	mockPS.mu.Lock()
	mockPS.seekEr = status.Error(codes.Unimplemented, "emulator does not implement Seek")
	mockPS.mu.Unlock()
	replaySel, err := eventhubs.ParseSelector(fmt.Sprintf("amqp.annotation.x-opt-sequence-number >= %d", seqs[1]))
	if err != nil {
		t.Fatalf("ParseSelector replay: %v", err)
	}
	if err := drv.OpenReceiver(ctx, "rx-seek-unimpl", "e2e-eh", "analytics", "0", replaySel); err != nil {
		t.Fatalf("OpenReceiver with codes.Unimplemented Seek err=%v, want nil", err)
	}
	replayed, err := drv.ReceiveEvents(ctx, "rx-seek-unimpl", "e2e-eh", "analytics", "0", 10, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("ReceiveEvents seek replay err=%v", err)
	}
	if len(replayed) != 2 || string(replayed[0].Body) != "dup-check-1" || string(replayed[1].Body) != "dup-check-2" {
		t.Fatalf("expected [dup-check-1 dup-check-2] on seek replay fallback, got %+v", replayed)
	}
	drv.CloseReceiver(ctx, "rx-seek-unimpl")

	// Also verify enqueued-time seek replay when Pub/Sub PublishTime is later than local clock.
	tsSel, err := eventhubs.ParseSelector(fmt.Sprintf("amqp.annotation.x-opt-enqueued-time >= %d", ev1[0].EnqueuedTimeUTC.UnixMilli()))
	if err != nil {
		t.Fatalf("ParseSelector ts replay: %v", err)
	}
	if err := drv.OpenReceiver(ctx, "rx-seek-ts", "e2e-eh", "analytics", "0", tsSel); err != nil {
		t.Fatalf("OpenReceiver ts replay err=%v", err)
	}
	tsReplayed, err := drv.ReceiveEvents(ctx, "rx-seek-ts", "e2e-eh", "analytics", "0", 10, 50*time.Millisecond)
	if err != nil || len(tsReplayed) < 1 {
		t.Fatalf("ReceiveEvents ts replay err=%v len=%d", err, len(tsReplayed))
	}
	drv.CloseReceiver(ctx, "rx-seek-ts")

	mockPS.mu.Lock()
	mockPS.seekEr = nil
	mockPS.mu.Unlock()

	// 4. EnsureHub, DeleteConsumerGroup, DeleteHub surface gRPC errors.
	mockPS.mu.Lock()
	mockPS.createTopicEr = status.Error(codes.PermissionDenied, "create topic denied")
	mockPS.mu.Unlock()
	if _, err := drv.EnsureHub(ctx, eventhubs.EventHubSeed{Name: "denied-hub", PartitionCount: 1}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected codes.PermissionDenied from EnsureHub, got %v", err)
	}
	if drv.HubExists(ctx, "denied-hub") {
		t.Fatalf("EnsureHub rollback failed: denied-hub should not exist in memory")
	}
	mockPS.mu.Lock()
	mockPS.createTopicEr = nil
	mockPS.mu.Unlock()

	mockPS.mu.Lock()
	mockPS.deleteSubEr = status.Error(codes.FailedPrecondition, "delete sub failed")
	mockPS.mu.Unlock()
	if err := drv.DeleteConsumerGroup(ctx, "e2e-eh", "analytics"); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected codes.FailedPrecondition from DeleteConsumerGroup, got %v", err)
	}
	mockPS.mu.Lock()
	mockPS.deleteSubEr = nil
	mockPS.mu.Unlock()

	mockPS.mu.Lock()
	mockPS.deleteTopicEr = status.Error(codes.FailedPrecondition, "delete topic failed")
	mockPS.mu.Unlock()
	if err := drv.DeleteHub(ctx, "e2e-eh"); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected codes.FailedPrecondition from DeleteHub, got %v", err)
	}
	mockPS.mu.Lock()
	mockPS.deleteTopicEr = nil
	mockPS.mu.Unlock()

	if err := drv.DeleteConsumerGroup(ctx, "e2e-eh", "analytics"); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("DeleteConsumerGroup cleanup failed: %v", err)
	}
}

func TestEventHubsMultiAuthHeaderSmugglingRejected(t *testing.T) {
	p, _, cleanup := newTestPipeline(t, auth.AuthModeWorkloadPassthrough, false, "")
	defer cleanup()

	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8088/eh1/messages", strings.NewReader(`{"Body":"hi"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Add("Authorization", "Custom dummy")
	req.Header.Add("Authorization", "Bearer forged.bad.jwt")
	rr := httptest.NewRecorder()
	p.ServeHTTP(rr, req)
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("multi-Auth header status = %d, want 401 (body=%s)", rr.Code, rr.Body.String())
	}
}

func TestEventHubsBareAndTabBearerRegressions(t *testing.T) {
	// 1. JWKSVerifier == nil in WORKLOAD_PASSTHROUGH: bare "Bearer", "Bearer\t", and "Bearer\tforged" MUST fail closed (401).
	pNil, _, cleanupNil := newTestPipeline(t, auth.AuthModeWorkloadPassthrough, false, "")
	defer cleanupNil()

	for _, hdr := range []string{"Bearer", "Bearer\t", "Bearer\tforged.bad.jwt", "Bearer forged.bad.jwt"} {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8088/eh1/messages", strings.NewReader(`{"Body":"hi"}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", hdr)
		rr := httptest.NewRecorder()
		pNil.ServeHTTP(rr, req)
		if rr.Code != http.StatusUnauthorized {
			t.Fatalf("nil JWKSVerifier %q status = %d, want 401 (body=%s)", hdr, rr.Code, rr.Body.String())
		}
	}

	// Unauthenticated request in WORKLOAD_PASSTHROUGH on missing hub returns 404 (not 401).
	reqAnon := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8088/eh1/messages", strings.NewReader(`{"Body":"hi"}`))
	reqAnon.Header.Set("Content-Type", "application/json")
	rrAnon := httptest.NewRecorder()
	pNil.ServeHTTP(rrAnon, reqAnon)
	if rrAnon.Code == http.StatusUnauthorized {
		t.Fatalf("unauthenticated request unexpectedly returned 401")
	}

	// 2. JWKSVerifier != nil in WORKLOAD_PASSTHROUGH: bare/tab-forged fail closed (401), valid Bearer\t reaches backend (not 401).
	mockSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/_debug/faults" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[]`))
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer mockSrv.Close()

	pJWKS, _, cleanupJWKS := newTestPipeline(t, auth.AuthModeWorkloadPassthrough, false, mockSrv.URL)
	defer cleanupJWKS()

	for _, hdr := range []string{"Bearer", "Bearer\t", "Bearer\tforged.bad.jwt", "Bearer forged.bad.jwt"} {
		req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8088/eh1/messages", strings.NewReader(`{"Body":"hi"}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", hdr)
		rr := httptest.NewRecorder()
		pJWKS.ServeHTTP(rr, req)
		if rr.Code != http.StatusUnauthorized {
			t.Fatalf("JWKS %q status = %d, want 401 (body=%s)", hdr, rr.Code, rr.Body.String())
		}
	}

	validTok := makeTestHS256JWT(t, "eh-user@corp.com")
	for _, hdr := range []string{"Bearer " + validTok, "Bearer\t" + validTok} {
		reqOK := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8088/e2e-eh/messages", strings.NewReader(`{"Body":"hi"}`))
		reqOK.Header.Set("Content-Type", "application/json")
		reqOK.Header.Set("Authorization", hdr)
		rrOK := httptest.NewRecorder()
		pJWKS.ServeHTTP(rrOK, reqOK)
		if rrOK.Code != http.StatusCreated {
			t.Fatalf("JWKS valid %q status = %d, want 201 (body=%s)", hdr[:8], rrOK.Code, rrOK.Body.String())
		}
	}
}

func TestEventHubsHTTPErrorOrigins(t *testing.T) {
	p, _, cleanup := newTestPipeline(t, auth.AuthModeWorkloadPassthrough, false, "")
	defer cleanup()

	// 1. Forged JWT -> 401 bridge-auth
	reqUnauth := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8088/e2e-eh/messages", strings.NewReader(`{"Body":"hi"}`))
	reqUnauth.Header.Set("Content-Type", "application/json")
	reqUnauth.Header.Set("Authorization", "Bearer forged.jwt.token")
	rrUnauth := httptest.NewRecorder()
	p.ServeHTTP(rrUnauth, reqUnauth)
	if rrUnauth.Code != http.StatusUnauthorized || rrUnauth.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeAuth) {
		t.Fatalf("forged JWT = %d origin=%q, want 401 bridge-auth", rrUnauth.Code, rrUnauth.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}

	// 2. Missing hub -> 404 gcp-backend
	reqMiss := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8088/missing-hub/messages", strings.NewReader(`{"Body":"hi"}`))
	reqMiss.Header.Set("Content-Type", "application/json")
	rrMiss := httptest.NewRecorder()
	p.ServeHTTP(rrMiss, reqMiss)
	if rrMiss.Code != http.StatusNotFound || rrMiss.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginGCPBackend) {
		t.Fatalf("missing hub = %d origin=%q, want 404 gcp-backend", rrMiss.Code, rrMiss.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}

	// 3. Invalid batch JSON -> 400 bridge-validation
	reqBad := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8088/e2e-eh/messages", strings.NewReader(`{bad-json`))
	reqBad.Header.Set("Content-Type", "application/vnd.microsoft.servicebus.json")
	rrBad := httptest.NewRecorder()
	p.ServeHTTP(rrBad, reqBad)
	if rrBad.Code != http.StatusBadRequest || rrBad.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeValidation) {
		t.Fatalf("bad JSON = %d origin=%q, want 400 bridge-validation", rrBad.Code, rrBad.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}
}

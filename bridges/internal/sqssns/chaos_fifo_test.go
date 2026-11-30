package sqssns

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

func activeLeasesGauge(t *testing.T, reg prometheus.Gatherer, bridge string) float64 {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("Gather metrics: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != "gcp_bridge_active_leases" {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, lp := range m.GetLabel() {
				if lp.GetName() == "bridge" && lp.GetValue() == bridge {
					return m.GetGauge().GetValue()
				}
			}
		}
	}
	return 0
}

func doChaosHTTP(t *testing.T, h *testHarness, method, target, body string) *httptest.ResponseRecorder {
	t.Helper()
	var req *http.Request
	if body != "" {
		req = httptest.NewRequest(method, target, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
	} else {
		req = httptest.NewRequest(method, target, nil)
	}
	rr := httptest.NewRecorder()
	h.rt.Pipeline.ServeHTTP(rr, req)
	return rr
}

func getSQSLeaseStats(t *testing.T, h *testHarness) map[string]any {
	t.Helper()
	rr := doChaosHTTP(t, h, http.MethodGet, "/_chaos/lease-stats", "")
	if rr.Code != http.StatusOK {
		t.Fatalf("GET /_chaos/lease-stats status=%d body=%s", rr.Code, rr.Body.String())
	}
	var out map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &out); err != nil {
		t.Fatalf("unmarshal lease-stats: %v", err)
	}
	return out
}

func TestChaosTimingActiveLeaseGaugeAndExpiry(t *testing.T) {
	t.Setenv("BRIDGE_CHAOS_ENABLE", "true")
	t.Setenv("BRIDGE_CHAOS_RENEW_INTERVAL", "30ms")
	t.Setenv("BRIDGE_CHAOS_EXTEND_DURATION", "120ms")
	t.Setenv("BRIDGE_CHAOS_VISIBILITY_MS", "120")
	t.Setenv("BRIDGE_CHAOS_TOMBSTONE_TTL", "2s")

	h := newHarness(t, auth.AuthModeWorkloadPassthrough, "", true)
	if !h.svc.cfg.Chaos.Enabled {
		t.Fatal("expected Chaos.Enabled=true")
	}
	if h.svc.cfg.Chaos.RenewInterval != 30*time.Millisecond ||
		h.svc.cfg.Chaos.ExtendDuration != 120*time.Millisecond ||
		h.svc.cfg.Chaos.VisibilityOverride != 120*time.Millisecond ||
		h.svc.cfg.Chaos.TombstoneTTL != 2*time.Second {
		t.Fatalf("unexpected chaos config: %+v", h.svc.cfg.Chaos)
	}

	rr := h.sqsJSON("AmazonSQS.CreateQueue", map[string]any{"QueueName": "chaos-q"})
	if rr.Code != http.StatusOK {
		t.Fatalf("CreateQueue: %d %s", rr.Code, rr.Body.String())
	}
	var cq struct {
		QueueUrl string `json:"QueueUrl"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &cq)

	rr = h.sqsJSON("AmazonSQS.SendMessage", map[string]any{
		"QueueUrl":    cq.QueueUrl,
		"MessageBody": "hello-chaos",
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("SendMessage: %d %s", rr.Code, rr.Body.String())
	}

	rr = h.sqsJSON("AmazonSQS.ReceiveMessage", map[string]any{
		"QueueUrl": cq.QueueUrl,
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("ReceiveMessage: %d %s", rr.Code, rr.Body.String())
	}
	var rm struct {
		Messages []struct {
			Body          string `json:"Body"`
			ReceiptHandle string `json:"ReceiptHandle"`
		} `json:"Messages"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &rm)
	if len(rm.Messages) != 1 || rm.Messages[0].Body != "hello-chaos" {
		t.Fatalf("unexpected ReceiveMessage: %+v", rm)
	}

	if got := activeLeasesGauge(t, h.rt.Telemetry.Metrics.Registry(), h.svc.cfg.BridgeName); got != 1 {
		t.Fatalf("expected gcp_bridge_active_leases == 1 during 120ms chaos lease, got %v", got)
	}

	rr = h.sqsJSON("AmazonSQS.DeleteMessage", map[string]any{
		"QueueUrl":      cq.QueueUrl,
		"ReceiptHandle": rm.Messages[0].ReceiptHandle,
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("DeleteMessage: %d %s", rr.Code, rr.Body.String())
	}
	if got := activeLeasesGauge(t, h.rt.Telemetry.Metrics.Registry(), h.svc.cfg.BridgeName); got != 0 {
		t.Fatalf("expected gcp_bridge_active_leases == 0 after DeleteMessage, got %v", got)
	}

	// Send second message and let its 120ms visibility timeout expire cleanly.
	rr = h.sqsJSON("AmazonSQS.SendMessage", map[string]any{
		"QueueUrl":    cq.QueueUrl,
		"MessageBody": "hello-expire",
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("SendMessage 2: %d %s", rr.Code, rr.Body.String())
	}
	rr = h.sqsJSON("AmazonSQS.ReceiveMessage", map[string]any{
		"QueueUrl": cq.QueueUrl,
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("ReceiveMessage 2: %d %s", rr.Code, rr.Body.String())
	}
	if got := activeLeasesGauge(t, h.rt.Telemetry.Metrics.Registry(), h.svc.cfg.BridgeName); got != 1 {
		t.Fatalf("expected gcp_bridge_active_leases == 1 before expiry, got %v", got)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if activeLeasesGauge(t, h.rt.Telemetry.Metrics.Registry(), h.svc.cfg.BridgeName) == 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if got := activeLeasesGauge(t, h.rt.Telemetry.Metrics.Registry(), h.svc.cfg.BridgeName); got != 0 {
		t.Fatalf("expected gcp_bridge_active_leases == 0 after 120ms expiry, got %v", got)
	}

	rr = h.sqsJSON("AmazonSQS.ReceiveMessage", map[string]any{
		"QueueUrl": cq.QueueUrl,
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("ReceiveMessage redelivery: %d %s", rr.Code, rr.Body.String())
	}
	rm.Messages = nil
	_ = json.Unmarshal(rr.Body.Bytes(), &rm)
	if len(rm.Messages) != 1 || rm.Messages[0].Body != "hello-expire" {
		t.Fatalf("expected immediate redelivery of hello-expire after 120ms expiry, got %+v", rm)
	}
	_ = h.sqsJSON("AmazonSQS.DeleteMessage", map[string]any{
		"QueueUrl":      cq.QueueUrl,
		"ReceiptHandle": rm.Messages[0].ReceiptHandle,
	})
}

func TestNemesis4ModifyAckFaultHook(t *testing.T) {
	// Gated behind BRIDGE_CHAOS_ENABLE=true: when unset, /_chaos/* must not activate.
	t.Setenv("BRIDGE_CHAOS_ENABLE", "")
	hDisabled := newHarness(t, auth.AuthModeWorkloadPassthrough, "", true)
	if rr := doChaosHTTP(t, hDisabled, http.MethodPost, "/_chaos/modify-ack-fault?streak=2", ""); rr.Code == http.StatusOK {
		t.Fatalf("expected /_chaos/modify-ack-fault to be disabled when BRIDGE_CHAOS_ENABLE is unset, got 200")
	}
	if rr := doChaosHTTP(t, hDisabled, http.MethodGet, "/_chaos/lease-stats", ""); rr.Code == http.StatusOK {
		t.Fatalf("expected /_chaos/lease-stats to be disabled when BRIDGE_CHAOS_ENABLE is unset, got 200")
	}

	t.Setenv("BRIDGE_CHAOS_ENABLE", "true")
	t.Setenv("BRIDGE_CHAOS_RENEW_INTERVAL", "25ms")
	t.Setenv("BRIDGE_CHAOS_EXTEND_DURATION", "120ms")
	t.Setenv("BRIDGE_CHAOS_VISIBILITY_MS", "1500")
	t.Setenv("BRIDGE_CHAOS_TOMBSTONE_TTL", "2s")

	h := newHarness(t, auth.AuthModeWorkloadPassthrough, "", true)
	rr := h.sqsJSON("AmazonSQS.CreateQueue", map[string]any{"QueueName": "nemesis-q"})
	if rr.Code != http.StatusOK {
		t.Fatalf("CreateQueue: %d %s", rr.Code, rr.Body.String())
	}
	var cq struct {
		QueueUrl string `json:"QueueUrl"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &cq)

	// Streak = 2 (< 3) must survive background renewal failures.
	_ = h.sqsJSON("AmazonSQS.SendMessage", map[string]any{"QueueUrl": cq.QueueUrl, "MessageBody": "survive"})
	rr = h.sqsJSON("AmazonSQS.ReceiveMessage", map[string]any{"QueueUrl": cq.QueueUrl})
	var rm struct {
		Messages []struct {
			Body          string `json:"Body"`
			ReceiptHandle string `json:"ReceiptHandle"`
		} `json:"Messages"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &rm)
	if len(rm.Messages) != 1 {
		t.Fatalf("expected 1 message, got %+v", rm)
	}

	if rr := doChaosHTTP(t, h, http.MethodPost, "/_chaos/modify-ack-fault?streak=2", ""); rr.Code != http.StatusOK {
		t.Fatalf("POST /_chaos/modify-ack-fault?streak=2: %d %s", rr.Code, rr.Body.String())
	}

	deadline := time.Now().Add(800 * time.Millisecond)
	for time.Now().Before(deadline) {
		stats := getSQSLeaseStats(t, h)
		if stats["injected_errors"].(float64) >= 2 && stats["fault_remaining"].(float64) == 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	stats := getSQSLeaseStats(t, h)
	if stats["injected_errors"].(float64) < 2 {
		t.Fatalf("expected >= 2 injected errors, got %v", stats)
	}
	if stats["evictions"].(float64) != 0 {
		t.Fatalf("expected 0 evictions for streak=2, got %v", stats)
	}
	if got := activeLeasesGauge(t, h.rt.Telemetry.Metrics.Registry(), h.svc.cfg.BridgeName); got != 1 {
		t.Fatalf("expected active lease to survive streak=2, got %v", got)
	}
	_ = h.sqsJSON("AmazonSQS.DeleteMessage", map[string]any{
		"QueueUrl":      cq.QueueUrl,
		"ReceiptHandle": rm.Messages[0].ReceiptHandle,
	})

	// Streak = 3 (== 3) must trigger StopReasonRenewalFailed eviction and redelivery.
	_ = h.sqsJSON("AmazonSQS.SendMessage", map[string]any{"QueueUrl": cq.QueueUrl, "MessageBody": "evict"})
	rr = h.sqsJSON("AmazonSQS.ReceiveMessage", map[string]any{"QueueUrl": cq.QueueUrl})
	rm.Messages = nil
	_ = json.Unmarshal(rr.Body.Bytes(), &rm)
	if len(rm.Messages) != 1 {
		t.Fatalf("expected 1 message before streak=3, got %+v", rm)
	}

	if rr := doChaosHTTP(t, h, http.MethodPost, "/_chaos/modify-ack-fault", `{"streak":3}`); rr.Code != http.StatusOK {
		t.Fatalf("POST /_chaos/modify-ack-fault json: %d %s", rr.Code, rr.Body.String())
	}

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		stats = getSQSLeaseStats(t, h)
		if stats["evictions"].(float64) >= 1 && activeLeasesGauge(t, h.rt.Telemetry.Metrics.Registry(), h.svc.cfg.BridgeName) == 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	stats = getSQSLeaseStats(t, h)
	if stats["evictions"].(float64) < 1 {
		t.Fatalf("expected eviction after streak=3, got %v", stats)
	}
	if got := activeLeasesGauge(t, h.rt.Telemetry.Metrics.Registry(), h.svc.cfg.BridgeName); got != 0 {
		t.Fatalf("expected active leases == 0 after eviction, got %v", got)
	}

	rr = h.sqsJSON("AmazonSQS.ReceiveMessage", map[string]any{"QueueUrl": cq.QueueUrl})
	rm.Messages = nil
	_ = json.Unmarshal(rr.Body.Bytes(), &rm)
	if len(rm.Messages) != 1 || rm.Messages[0].Body != "evict" {
		t.Fatalf("expected redelivery of 'evict' after renewal failure eviction, got %+v", rm)
	}
	_ = h.sqsJSON("AmazonSQS.DeleteMessage", map[string]any{
		"QueueUrl":      cq.QueueUrl,
		"ReceiptHandle": rm.Messages[0].ReceiptHandle,
	})
}

func TestSQSFIFOMemoryMultiPullBlocksSameGroup(t *testing.T) {
	h := newHarness(t, auth.AuthModeWorkloadPassthrough, "", true)
	rr := h.sqsJSON("AmazonSQS.CreateQueue", map[string]any{
		"QueueName": "orders.fifo",
		"Attributes": map[string]string{
			"FifoQueue":                 "true",
			"ContentBasedDeduplication": "false",
		},
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("CreateQueue: %d %s", rr.Code, rr.Body.String())
	}
	var cq struct {
		QueueUrl string `json:"QueueUrl"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &cq)

	msgs := []struct {
		group string
		dedup string
		body  string
	}{
		{"groupA", "d1", "a1"},
		{"groupA", "d2", "a2"},
		{"groupA", "d3", "a3"},
		{"groupB", "d4", "b1"},
		{"groupB", "d5", "b2"},
	}
	for _, m := range msgs {
		rr = h.sqsJSON("AmazonSQS.SendMessage", map[string]any{
			"QueueUrl":               cq.QueueUrl,
			"MessageBody":            m.body,
			"MessageGroupId":         m.group,
			"MessageDeduplicationId": m.dedup,
		})
		if rr.Code != http.StatusOK {
			t.Fatalf("SendMessage %s: %d %s", m.body, rr.Code, rr.Body.String())
		}
	}

	rr = h.sqsJSON("AmazonSQS.ReceiveMessage", map[string]any{
		"QueueUrl":            cq.QueueUrl,
		"MaxNumberOfMessages": 10,
		"VisibilityTimeout":   30,
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("ReceiveMessage batch: %d %s", rr.Code, rr.Body.String())
	}
	var rm struct {
		Messages []struct {
			Body          string `json:"Body"`
			ReceiptHandle string `json:"ReceiptHandle"`
		} `json:"Messages"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &rm)
	if len(rm.Messages) != 2 {
		t.Fatalf("expected 1 msg per group (2 total), got %d: %+v", len(rm.Messages), rm.Messages)
	}
	if rm.Messages[0].Body != "a1" || rm.Messages[1].Body != "b1" {
		t.Fatalf("expected [a1 b1], got %+v", rm.Messages)
	}

	// Delete a1 so only groupA becomes eligible again; groupB remains blocked until b1 is deleted.
	_ = h.sqsJSON("AmazonSQS.DeleteMessage", map[string]any{
		"QueueUrl":      cq.QueueUrl,
		"ReceiptHandle": rm.Messages[0].ReceiptHandle,
	})
	rr = h.sqsJSON("AmazonSQS.ReceiveMessage", map[string]any{
		"QueueUrl":            cq.QueueUrl,
		"MaxNumberOfMessages": 10,
		"VisibilityTimeout":   30,
	})
	rm.Messages = nil
	_ = json.Unmarshal(rr.Body.Bytes(), &rm)
	if len(rm.Messages) != 1 || rm.Messages[0].Body != "a2" {
		t.Fatalf("expected only a2 while b1 is in-flight, got %+v", rm.Messages)
	}
}

type fakeSQSPubSubServer struct {
	pubsubpb.UnimplementedPublisherServer
	pubsubpb.UnimplementedSubscriberServer
	mu         sync.Mutex
	topics     map[string]*pubsubpb.Topic
	subs       map[string]*pubsubpb.Subscription
	msgs       []*pubsubpb.ReceivedMessage
	modAckReqs []*pubsubpb.ModifyAckDeadlineRequest
}

func (f *fakeSQSPubSubServer) GetTopic(_ context.Context, req *pubsubpb.GetTopicRequest) (*pubsubpb.Topic, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, ok := f.topics[req.Topic]
	if !ok {
		return nil, status.Error(codes.NotFound, "topic not found")
	}
	return t, nil
}

func (f *fakeSQSPubSubServer) CreateTopic(_ context.Context, req *pubsubpb.Topic) (*pubsubpb.Topic, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.topics == nil {
		f.topics = make(map[string]*pubsubpb.Topic)
	}
	f.topics[req.Name] = req
	return req, nil
}

func (f *fakeSQSPubSubServer) GetSubscription(_ context.Context, req *pubsubpb.GetSubscriptionRequest) (*pubsubpb.Subscription, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.subs[req.Subscription]
	if !ok {
		return nil, status.Error(codes.NotFound, "sub not found")
	}
	return s, nil
}

func (f *fakeSQSPubSubServer) CreateSubscription(_ context.Context, req *pubsubpb.Subscription) (*pubsubpb.Subscription, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.subs == nil {
		f.subs = make(map[string]*pubsubpb.Subscription)
	}
	f.subs[req.Name] = req
	return req, nil
}

func (f *fakeSQSPubSubServer) Pull(_ context.Context, req *pubsubpb.PullRequest) (*pubsubpb.PullResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	max := int(req.MaxMessages)
	if max <= 0 || max > len(f.msgs) {
		max = len(f.msgs)
	}
	out := append([]*pubsubpb.ReceivedMessage(nil), f.msgs[:max]...)
	f.msgs = append([]*pubsubpb.ReceivedMessage(nil), f.msgs[max:]...)
	return &pubsubpb.PullResponse{ReceivedMessages: out}, nil
}

func (f *fakeSQSPubSubServer) ModifyAckDeadline(_ context.Context, req *pubsubpb.ModifyAckDeadlineRequest) (*emptypb.Empty, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.modAckReqs = append(f.modAckReqs, req)
	return &emptypb.Empty{}, nil
}

func (f *fakeSQSPubSubServer) Acknowledge(_ context.Context, _ *pubsubpb.AcknowledgeRequest) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, nil
}

func TestPubSubDriverSubSecondCeilFIFOOrderingAndFallbackAttempts(t *testing.T) {
	srv := &fakeSQSPubSubServer{}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	gs := grpc.NewServer()
	pubsubpb.RegisterPublisherServer(gs, srv)
	pubsubpb.RegisterSubscriberServer(gs, srv)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(func() {
		gs.Stop()
		_ = lis.Close()
	})

	ctx := context.Background()
	drv, err := NewPubSubDriver(ctx, Config{
		GCPProjectID:       "p",
		PubSubEmulatorHost: lis.Addr().String(),
	})
	if err != nil {
		t.Fatalf("NewPubSubDriver: %v", err)
	}
	defer func() { _ = drv.Close() }()

	// 1. Sub-second ModifyAckDeadline ceil semantics: 300ms->1s, 1500ms->2s, 0->0.
	if err := drv.ModifyAckDeadline(ctx, "sub1", "ack-1", 300*time.Millisecond); err != nil {
		t.Fatalf("ModifyAckDeadline 300ms: %v", err)
	}
	if err := drv.ModifyAckDeadline(ctx, "sub1", "ack-2", 1500*time.Millisecond); err != nil {
		t.Fatalf("ModifyAckDeadline 1500ms: %v", err)
	}
	if err := drv.ModifyAckDeadline(ctx, "sub1", "ack-3", 0); err != nil {
		t.Fatalf("ModifyAckDeadline 0: %v", err)
	}
	srv.mu.Lock()
	if len(srv.modAckReqs) != 3 ||
		srv.modAckReqs[0].AckDeadlineSeconds != 1 ||
		srv.modAckReqs[1].AckDeadlineSeconds != 2 ||
		srv.modAckReqs[2].AckDeadlineSeconds != 0 {
		t.Fatalf("unexpected ModifyAckDeadline seconds: %+v", srv.modAckReqs)
	}
	srv.mu.Unlock()

	// 2. Fallback attempt counter when emulator reports DeliveryAttempt == 0 + FIFO inFlightGroups blocking.
	qMeta, err := drv.CreateQueue(ctx, QueueSeed{Name: "orders.fifo", Fifo: true}, nil)
	if err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}

	srv.mu.Lock()
	srv.msgs = []*pubsubpb.ReceivedMessage{
		{
			AckId:           "ack-g1-a",
			DeliveryAttempt: 0,
			Message: &pubsubpb.PubsubMessage{
				MessageId:   "msg-1",
				OrderingKey: "g1",
				Data:        []byte("first"),
			},
		},
		{
			AckId:           "ack-g1-b",
			DeliveryAttempt: 0,
			Message: &pubsubpb.PubsubMessage{
				MessageId:   "msg-2",
				OrderingKey: "g1",
				Data:        []byte("second"),
			},
		},
	}
	srv.mu.Unlock()

	batch1, err := drv.PullQueue(ctx, qMeta.Name, 10, 100*time.Millisecond)
	if err != nil {
		t.Fatalf("PullQueue 1: %v", err)
	}
	if len(batch1) != 1 || batch1[0].Body != "first" || batch1[0].DeliveryAttempt != 1 {
		t.Fatalf("expected 1 FIFO msg ('first', attempt=1), got %+v", batch1)
	}

	// While ack-g1-a is still in-flight, g1 is blocked -> pull returns empty until released.
	srv.mu.Lock()
	srv.msgs = []*pubsubpb.ReceivedMessage{
		{
			AckId:           "ack-g1-b2",
			DeliveryAttempt: 0,
			Message: &pubsubpb.PubsubMessage{
				MessageId:   "msg-2",
				OrderingKey: "g1",
				Data:        []byte("second"),
			},
		},
	}
	srv.mu.Unlock()
	batchBlocked, err := drv.PullQueue(ctx, qMeta.Name, 10, 60*time.Millisecond)
	if err != nil {
		t.Fatalf("PullQueue blocked: %v", err)
	}
	if len(batchBlocked) != 0 {
		t.Fatalf("expected 0 messages while group g1 in-flight, got %+v", batchBlocked)
	}

	// Simulate visibility expiry / Nack via ModifyAckDeadline(..., 0): releases group lease while keeping fallback attempt counter.
	if err := drv.ModifyAckDeadline(ctx, qMeta.SubName, "ack-g1-a", 0); err != nil {
		t.Fatalf("ModifyAckDeadline Nack: %v", err)
	}

	// Simulate redelivery of msg-1 (emulator DeliveryAttempt==0).
	srv.mu.Lock()
	srv.msgs = []*pubsubpb.ReceivedMessage{
		{
			AckId:           "ack-g1-a2",
			DeliveryAttempt: 0,
			Message: &pubsubpb.PubsubMessage{
				MessageId:   "msg-1",
				OrderingKey: "g1",
				Data:        []byte("first"),
			},
		},
	}
	srv.mu.Unlock()
	batch2, err := drv.PullQueue(ctx, qMeta.Name, 10, 100*time.Millisecond)
	if err != nil {
		t.Fatalf("PullQueue 2: %v", err)
	}
	if len(batch2) != 1 || batch2[0].DeliveryAttempt != 2 {
		t.Fatalf("expected fallback DeliveryAttempt == 2 on redelivery, got %+v", batch2)
	}
	if err := drv.Acknowledge(ctx, qMeta.SubName, "ack-g1-a2"); err != nil {
		t.Fatalf("Acknowledge: %v", err)
	}
}

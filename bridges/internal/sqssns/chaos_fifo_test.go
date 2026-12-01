package sqssns

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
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

	// Idle groupA delivers up to MaxNumberOfMessages consecutive messages in one batch.
	rr = h.sqsJSON("AmazonSQS.ReceiveMessage", map[string]any{
		"QueueUrl":            cq.QueueUrl,
		"MaxNumberOfMessages": 2,
		"VisibilityTimeout":   30,
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("ReceiveMessage batch 1: %d %s", rr.Code, rr.Body.String())
	}
	var rm struct {
		Messages []struct {
			Body          string `json:"Body"`
			ReceiptHandle string `json:"ReceiptHandle"`
		} `json:"Messages"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &rm)
	if len(rm.Messages) != 2 || rm.Messages[0].Body != "a1" || rm.Messages[1].Body != "a2" {
		t.Fatalf("expected [a1 a2] from idle groupA, got %+v", rm.Messages)
	}

	// Next ReceiveMessage(10): a3 is blocked because [a1, a2] are in-flight in groupA, so idle groupB returns [b1, b2].
	rr = h.sqsJSON("AmazonSQS.ReceiveMessage", map[string]any{
		"QueueUrl":            cq.QueueUrl,
		"MaxNumberOfMessages": 10,
		"VisibilityTimeout":   30,
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("ReceiveMessage batch 2: %d %s", rr.Code, rr.Body.String())
	}
	var rm2 struct {
		Messages []struct {
			Body          string `json:"Body"`
			ReceiptHandle string `json:"ReceiptHandle"`
		} `json:"Messages"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &rm2)
	if len(rm2.Messages) != 2 || rm2.Messages[0].Body != "b1" || rm2.Messages[1].Body != "b2" {
		t.Fatalf("expected [b1 b2] while groupA [a1 a2] in-flight, got %+v", rm2.Messages)
	}

	// Deleting only a1 keeps groupA blocked while a2 is still in-flight.
	_ = h.sqsJSON("AmazonSQS.DeleteMessage", map[string]any{
		"QueueUrl":      cq.QueueUrl,
		"ReceiptHandle": rm.Messages[0].ReceiptHandle,
	})
	rr = h.sqsJSON("AmazonSQS.ReceiveMessage", map[string]any{
		"QueueUrl":            cq.QueueUrl,
		"MaxNumberOfMessages": 10,
		"VisibilityTimeout":   30,
	})
	var rmEmpty struct {
		Messages []struct {
			Body          string `json:"Body"`
			ReceiptHandle string `json:"ReceiptHandle"`
		} `json:"Messages"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &rmEmpty)
	if len(rmEmpty.Messages) != 0 {
		t.Fatalf("expected 0 messages while a2 and [b1 b2] remain in-flight, got %+v", rmEmpty.Messages)
	}

	// Deleting a2 unlocks groupA so a3 is delivered while groupB stays blocked.
	_ = h.sqsJSON("AmazonSQS.DeleteMessage", map[string]any{
		"QueueUrl":      cq.QueueUrl,
		"ReceiptHandle": rm.Messages[1].ReceiptHandle,
	})
	rr = h.sqsJSON("AmazonSQS.ReceiveMessage", map[string]any{
		"QueueUrl":            cq.QueueUrl,
		"MaxNumberOfMessages": 10,
		"VisibilityTimeout":   30,
	})
	var rm3 struct {
		Messages []struct {
			Body          string `json:"Body"`
			ReceiptHandle string `json:"ReceiptHandle"`
		} `json:"Messages"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &rm3)
	if len(rm3.Messages) != 1 || rm3.Messages[0].Body != "a3" {
		t.Fatalf("expected [a3] after deleting both a1 and a2 while groupB still in-flight, got %+v", rm3.Messages)
	}
}

type fakeSQSPubSubServer struct {
	pubsubpb.UnimplementedPublisherServer
	pubsubpb.UnimplementedSubscriberServer
	mu              sync.Mutex
	topics          map[string]*pubsubpb.Topic
	subs            map[string]*pubsubpb.Subscription
	msgs            []*pubsubpb.ReceivedMessage
	modAckReqs      []*pubsubpb.ModifyAckDeadlineRequest
	seq             int
	ignoreMaxOnPull bool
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
	if f.ignoreMaxOnPull || max <= 0 || max > len(f.msgs) {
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

func (f *fakeSQSPubSubServer) Publish(_ context.Context, req *pubsubpb.PublishRequest) (*pubsubpb.PublishResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var ids []string
	for _, m := range req.Messages {
		f.seq++
		id := fmt.Sprintf("ps-%d", f.seq)
		cp := &pubsubpb.PubsubMessage{
			MessageId:   id,
			Data:        append([]byte(nil), m.Data...),
			Attributes:  maps.Clone(m.Attributes),
			OrderingKey: m.OrderingKey,
		}
		f.msgs = append(f.msgs, &pubsubpb.ReceivedMessage{
			AckId:   fmt.Sprintf("ack-%d", f.seq),
			Message: cp,
		})
		ids = append(ids, id)
	}
	return &pubsubpb.PublishResponse{MessageIds: ids}, nil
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
	if len(batch1) != 2 || batch1[0].Body != "first" || batch1[0].DeliveryAttempt != 1 || batch1[1].Body != "second" || batch1[1].DeliveryAttempt != 1 {
		t.Fatalf("expected 2 FIFO msgs (['first', 'second'], attempt=1), got %+v", batch1)
	}

	// While [ack-g1-a, ack-g1-b] are still in-flight, g1 is blocked -> pull returns empty until both are released.
	srv.mu.Lock()
	srv.msgs = []*pubsubpb.ReceivedMessage{
		{
			AckId:           "ack-g1-c",
			DeliveryAttempt: 0,
			Message: &pubsubpb.PubsubMessage{
				MessageId:   "msg-3",
				OrderingKey: "g1",
				Data:        []byte("third"),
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

	// Partial release (Nack ack-g1-a only while ack-g1-b remains in-flight): group g1 MUST stay blocked.
	if err := drv.ModifyAckDeadline(ctx, qMeta.SubName, "ack-g1-a", 0); err != nil {
		t.Fatalf("ModifyAckDeadline Nack a: %v", err)
	}
	srv.mu.Lock()
	srv.msgs = []*pubsubpb.ReceivedMessage{
		{
			AckId:           "ack-g1-c2",
			DeliveryAttempt: 0,
			Message: &pubsubpb.PubsubMessage{
				MessageId:   "msg-3",
				OrderingKey: "g1",
				Data:        []byte("third"),
			},
		},
	}
	srv.mu.Unlock()
	batchStillBlocked, err := drv.PullQueue(ctx, qMeta.Name, 10, 60*time.Millisecond)
	if err != nil {
		t.Fatalf("PullQueue partial release: %v", err)
	}
	if len(batchStillBlocked) != 0 {
		t.Fatalf("expected 0 messages while ack-g1-b still in-flight, got %+v", batchStillBlocked)
	}

	// Release ack-g1-b too: group g1 is now unlocked -> redelivery of msg-1 preserves fallback attempt counter.
	if err := drv.ModifyAckDeadline(ctx, qMeta.SubName, "ack-g1-b", 0); err != nil {
		t.Fatalf("ModifyAckDeadline Nack b: %v", err)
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

func TestPubSubDriverFIFOBatchDeliveryPartialAckAndOutOfOrderArrival(t *testing.T) {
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

	qMeta, err := drv.CreateQueue(ctx, QueueSeed{Name: "batch.fifo", Fifo: true}, nil)
	if err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}

	// 1. Publish m1, m2 in grp-1 -> PullQueue(10) delivers [m1, m2] in one batch.
	if _, err := drv.PublishToQueue(ctx, qMeta.Name, PublishReq{Body: "m1", OrderingKey: "grp-1"}); err != nil {
		t.Fatalf("Publish m1: %v", err)
	}
	if _, err := drv.PublishToQueue(ctx, qMeta.Name, PublishReq{Body: "m2", OrderingKey: "grp-1"}); err != nil {
		t.Fatalf("Publish m2: %v", err)
	}
	b1, err := drv.PullQueue(ctx, qMeta.Name, 10, 0)
	if err != nil {
		t.Fatalf("PullQueue 1: %v", err)
	}
	if len(b1) != 2 || b1[0].Body != "m1" || b1[1].Body != "m2" {
		t.Fatalf("expected [m1 m2], got %+v", b1)
	}

	// 2. Publish m3 in grp-1, ack ONLY m1 -> m3 must stay blocked while m2 is in-flight.
	if _, err := drv.PublishToQueue(ctx, qMeta.Name, PublishReq{Body: "m3", OrderingKey: "grp-1"}); err != nil {
		t.Fatalf("Publish m3: %v", err)
	}
	if err := drv.Acknowledge(ctx, qMeta.SubName, b1[0].AckID); err != nil {
		t.Fatalf("Ack m1: %v", err)
	}
	bBlocked, err := drv.PullQueue(ctx, qMeta.Name, 10, 0)
	if err != nil {
		t.Fatalf("PullQueue blocked: %v", err)
	}
	if len(bBlocked) != 0 {
		t.Fatalf("expected 0 messages while m2 is still in-flight, got %+v", bBlocked)
	}

	// 3. Ack m2 -> m3 (previously buffered) is now delivered immediately.
	if err := drv.Acknowledge(ctx, qMeta.SubName, b1[1].AckID); err != nil {
		t.Fatalf("Ack m2: %v", err)
	}
	b2, err := drv.PullQueue(ctx, qMeta.Name, 10, 0)
	if err != nil {
		t.Fatalf("PullQueue 2: %v", err)
	}
	if len(b2) != 1 || b2[0].Body != "m3" {
		t.Fatalf("expected [m3] after m2 acked, got %+v", b2)
	}
	if err := drv.Acknowledge(ctx, qMeta.SubName, b2[0].AckID); err != nil {
		t.Fatalf("Ack m3: %v", err)
	}

	// 4. Out-of-order Pub/Sub arrival [o2, o1] in grp-2 -> PullQueue(10) delivers [o1, o2] in exact FIFO order.
	if _, err := drv.PublishToQueue(ctx, qMeta.Name, PublishReq{Body: "o1", OrderingKey: "grp-2"}); err != nil {
		t.Fatalf("Publish o1: %v", err)
	}
	if _, err := drv.PublishToQueue(ctx, qMeta.Name, PublishReq{Body: "o2", OrderingKey: "grp-2"}); err != nil {
		t.Fatalf("Publish o2: %v", err)
	}
	srv.mu.Lock()
	if len(srv.msgs) != 2 {
		srv.mu.Unlock()
		t.Fatalf("expected 2 queued msgs for out-of-order test, got %d", len(srv.msgs))
	}
	srv.msgs[0], srv.msgs[1] = srv.msgs[1], srv.msgs[0]
	srv.mu.Unlock()

	b3, err := drv.PullQueue(ctx, qMeta.Name, 10, 0)
	if err != nil {
		t.Fatalf("PullQueue 3 (out-of-order): %v", err)
	}
	if len(b3) != 2 || b3[0].Body != "o1" || b3[1].Body != "o2" {
		t.Fatalf("expected [o1 o2] in exact FIFO order despite out-of-order Pub/Sub arrival, got %+v", b3)
	}
	if err := drv.Acknowledge(ctx, qMeta.SubName, b3[0].AckID, b3[1].AckID); err != nil {
		t.Fatalf("Ack o1/o2: %v", err)
	}
}

func TestSQSFIFOMemoryDelayedHeadBlocksSameGroup(t *testing.T) {
	h := newHarness(t, auth.AuthModeWorkloadPassthrough, "", true)
	rr := h.sqsJSON("AmazonSQS.CreateQueue", map[string]any{
		"QueueName": "delayed-fifo.fifo",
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

	// Send delay-head (DelaySeconds=1) then delay-tail (DelaySeconds=0) in the same MessageGroupId.
	rr = h.sqsJSON("AmazonSQS.SendMessage", map[string]any{
		"QueueUrl":               cq.QueueUrl,
		"MessageBody":            "delay-head",
		"MessageGroupId":         "g-delay",
		"MessageDeduplicationId": "dh-1",
		"DelaySeconds":           1,
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("SendMessage delay-head: %d %s", rr.Code, rr.Body.String())
	}
	rr = h.sqsJSON("AmazonSQS.SendMessage", map[string]any{
		"QueueUrl":               cq.QueueUrl,
		"MessageBody":            "delay-tail",
		"MessageGroupId":         "g-delay",
		"MessageDeduplicationId": "dt-1",
		"DelaySeconds":           0,
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("SendMessage delay-tail: %d %s", rr.Code, rr.Body.String())
	}

	// Verify ApproximateNumberOfMessagesDelayed is not double-counted (1 visible, 1 delayed).
	attrs, err := h.svc.GetQueueAttributes(context.Background(), "delayed-fifo.fifo", []string{"All"})
	if err != nil {
		t.Fatalf("GetQueueAttributes: %v", err)
	}
	if attrs["ApproximateNumberOfMessages"] != "1" || attrs["ApproximateNumberOfMessagesDelayed"] != "1" {
		t.Fatalf("expected 1 visible and 1 delayed, got visible=%s delayed=%s",
			attrs["ApproximateNumberOfMessages"], attrs["ApproximateNumberOfMessagesDelayed"])
	}

	// Immediate ReceiveMessage(MaxNumberOfMessages=10) MUST return 0 messages (delay-tail MUST NOT jump ahead).
	rr = h.sqsJSON("AmazonSQS.ReceiveMessage", map[string]any{
		"QueueUrl":            cq.QueueUrl,
		"MaxNumberOfMessages": 10,
		"WaitTimeSeconds":     0,
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("ReceiveMessage immediate: %d %s", rr.Code, rr.Body.String())
	}
	var rmEmpty struct {
		Messages []struct {
			Body          string `json:"Body"`
			ReceiptHandle string `json:"ReceiptHandle"`
		} `json:"Messages"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &rmEmpty)
	if len(rmEmpty.Messages) != 0 {
		t.Fatalf("expected 0 messages while delay-head is delayed (delay-tail must not jump ahead), got %+v", rmEmpty.Messages)
	}

	// Wait until DelaySeconds=1 elapses and assert exact FIFO order ["delay-head", "delay-tail"].
	time.Sleep(1100 * time.Millisecond)
	rr = h.sqsJSON("AmazonSQS.ReceiveMessage", map[string]any{
		"QueueUrl":            cq.QueueUrl,
		"MaxNumberOfMessages": 10,
		"WaitTimeSeconds":     2,
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("ReceiveMessage after delay: %d %s", rr.Code, rr.Body.String())
	}
	var rm struct {
		Messages []struct {
			Body          string `json:"Body"`
			ReceiptHandle string `json:"ReceiptHandle"`
		} `json:"Messages"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &rm)
	if len(rm.Messages) != 2 || rm.Messages[0].Body != "delay-head" || rm.Messages[1].Body != "delay-tail" {
		t.Fatalf("expected [delay-head delay-tail] in exact FIFO order after delay, got %+v", rm.Messages)
	}
}

func TestPubSubDriverReleaseUntrackedAckLeaseClearsInFlightGroups(t *testing.T) {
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

	qMeta, err := drv.CreateQueue(ctx, QueueSeed{Name: "untracked.fifo", Fifo: true}, nil)
	if err != nil {
		t.Fatalf("CreateQueue: %v", err)
	}

	// 1. Direct release of an untracked ackID (absent from d.ackMeta) clears inFlightGroups cleanly.
	drv.stateMu.Lock()
	drv.addGroupLeaseLocked(qMeta.SubName, "g-direct", "ack-untracked-1", time.Now())
	drv.addGroupLeaseLocked(qMeta.SubName, "g-modack", "ack-untracked-2", time.Now())
	drv.stateMu.Unlock()

	drv.releaseGroupLeaseDirect(qMeta.SubName, "g-direct", "ack-untracked-1")
	if err := drv.ModifyAckDeadline(ctx, qMeta.SubName, "ack-untracked-2", 0); err != nil {
		t.Fatalf("ModifyAckDeadline 0: %v", err)
	}

	drv.stateMu.Lock()
	if len(drv.inFlightGroups[qMeta.SubName]["g-direct"]) != 0 {
		drv.stateMu.Unlock()
		t.Fatalf("expected g-direct lease cleared after releaseGroupLeaseDirect")
	}
	if len(drv.inFlightGroups[qMeta.SubName]["g-modack"]) != 0 {
		drv.stateMu.Unlock()
		t.Fatalf("expected g-modack lease cleared after ModifyAckDeadline(0) on untracked ackID")
	}
	drv.stateMu.Unlock()

	// 2. PullQueue overflow (len(out) >= maxMessages) on external fifoArrivalDeliver does not leak lease.
	srv.mu.Lock()
	srv.ignoreMaxOnPull = true
	srv.msgs = []*pubsubpb.ReceivedMessage{
		{
			AckId: "ack-keep",
			Message: &pubsubpb.PubsubMessage{
				MessageId:   "ext-1",
				OrderingKey: "g1",
				Data:        []byte("keep"),
			},
		},
		{
			AckId: "ack-overflow",
			Message: &pubsubpb.PubsubMessage{
				MessageId:   "ext-2",
				OrderingKey: "g2",
				Data:        []byte("overflow"),
			},
		},
	}
	srv.mu.Unlock()

	pulled, err := drv.PullQueue(ctx, qMeta.Name, 1, 0)
	if err != nil {
		t.Fatalf("PullQueue max=1: %v", err)
	}
	if len(pulled) != 1 || pulled[0].Body != "keep" {
		t.Fatalf("expected [keep], got %+v", pulled)
	}

	drv.stateMu.Lock()
	leakedG2 := len(drv.inFlightGroups[qMeta.SubName]["g2"])
	drv.stateMu.Unlock()
	if leakedG2 != 0 {
		t.Fatalf("expected 0 in-flight leases for overflowed group g2, got %d", leakedG2)
	}

	// Re-queue ext-2 (simulating Nack redelivery) and verify g2 is immediately deliverable.
	srv.mu.Lock()
	srv.ignoreMaxOnPull = false
	srv.msgs = []*pubsubpb.ReceivedMessage{
		{
			AckId: "ack-overflow-redelivered",
			Message: &pubsubpb.PubsubMessage{
				MessageId:   "ext-2",
				OrderingKey: "g2",
				Data:        []byte("overflow"),
			},
		},
	}
	srv.mu.Unlock()

	pulled2, err := drv.PullQueue(ctx, qMeta.Name, 1, 0)
	if err != nil {
		t.Fatalf("PullQueue redelivery: %v", err)
	}
	if len(pulled2) != 1 || pulled2[0].Body != "overflow" {
		t.Fatalf("expected immediate redelivery of overflowed message, got %+v", pulled2)
	}
}

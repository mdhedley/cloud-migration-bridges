package servicebus_test

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/servicebus"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

func doSBHTTP(t *testing.T, p http.Handler, method, target, body string) *httptest.ResponseRecorder {
	t.Helper()
	var req *http.Request
	if body != "" {
		req = httptest.NewRequest(method, target, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
	} else {
		req = httptest.NewRequest(method, target, nil)
	}
	rr := httptest.NewRecorder()
	p.ServeHTTP(rr, req)
	return rr
}

func scrapeSBActiveLeases(t *testing.T, p http.Handler) float64 {
	t.Helper()
	rr := doSBHTTP(t, p, http.MethodGet, "/metrics", "")
	if rr.Code != http.StatusOK {
		t.Fatalf("GET /metrics: %d %s", rr.Code, rr.Body.String())
	}
	for _, line := range strings.Split(rr.Body.String(), "\n") {
		if strings.HasPrefix(line, "gcp_bridge_active_leases{") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				v, err := strconv.ParseFloat(fields[len(fields)-1], 64)
				if err == nil {
					return v
				}
			}
		}
	}
	return 0
}

func getSBLeaseStats(t *testing.T, p http.Handler) map[string]any {
	t.Helper()
	rr := doSBHTTP(t, p, http.MethodGet, "/_chaos/lease-stats", "")
	if rr.Code != http.StatusOK {
		t.Fatalf("GET /_chaos/lease-stats: %d %s", rr.Code, rr.Body.String())
	}
	var out map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &out); err != nil {
		t.Fatalf("unmarshal lease-stats: %v", err)
	}
	return out
}

func TestServiceBusChaosTimingActiveLeaseGaugeSessionLockAndExpiry(t *testing.T) {
	t.Setenv("BRIDGE_CHAOS_ENABLE", "true")
	t.Setenv("BRIDGE_CHAOS_RENEW_INTERVAL", "30ms")
	t.Setenv("BRIDGE_CHAOS_EXTEND_DURATION", "120ms")
	t.Setenv("BRIDGE_CHAOS_VISIBILITY_MS", "120")
	t.Setenv("BRIDGE_CHAOS_TOMBSTONE_TTL", "2s")

	p, svc, cleanup := newTestPipeline(t, true, "")
	defer cleanup()

	ctx := context.Background()
	if _, err := svc.Backend().EnsureQueue(ctx, servicebus.QueueSeed{
		Name:                "chaos-sb",
		LockDurationSeconds: 30,
		MaxDeliveryCount:    5,
	}); err != nil {
		t.Fatalf("EnsureQueue: %v", err)
	}

	if _, err := svc.SendMessage(ctx, "chaos-sb", servicebus.Message{
		MessageID: "sb-1",
		Body:      []byte("hello-sb-chaos"),
	}); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}

	msgs, err := svc.ReceivePeekLock(ctx, "chaos-sb", 1, "", 200*time.Millisecond, "")
	if err != nil || len(msgs) != 1 {
		t.Fatalf("ReceivePeekLock: msgs=%v err=%v", msgs, err)
	}
	if got := scrapeSBActiveLeases(t, p); got != 1 {
		t.Fatalf("expected gcp_bridge_active_leases == 1 while locked, got %v", got)
	}
	if err := svc.CompleteMessage(ctx, msgs[0].LockToken, 0); err != nil {
		t.Fatalf("CompleteMessage: %v", err)
	}
	if got := scrapeSBActiveLeases(t, p); got != 0 {
		t.Fatalf("expected gcp_bridge_active_leases == 0 after CompleteMessage, got %v", got)
	}

	// Send second message and verify 120ms lock expires and redelivers cleanly.
	if _, err := svc.SendMessage(ctx, "chaos-sb", servicebus.Message{
		MessageID: "sb-2",
		Body:      []byte("hello-sb-expire"),
	}); err != nil {
		t.Fatalf("SendMessage 2: %v", err)
	}
	msgs, err = svc.ReceivePeekLock(ctx, "chaos-sb", 1, "", 200*time.Millisecond, "")
	if err != nil || len(msgs) != 1 {
		t.Fatalf("ReceivePeekLock 2: msgs=%v err=%v", msgs, err)
	}
	if got := scrapeSBActiveLeases(t, p); got != 1 {
		t.Fatalf("expected gcp_bridge_active_leases == 1 before 120ms expiry, got %v", got)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if scrapeSBActiveLeases(t, p) == 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if got := scrapeSBActiveLeases(t, p); got != 0 {
		t.Fatalf("expected gcp_bridge_active_leases == 0 after 120ms expiry, got %v", got)
	}

	msgs, err = svc.ReceivePeekLock(ctx, "chaos-sb", 1, "", 200*time.Millisecond, "")
	if err != nil || len(msgs) != 1 || string(msgs[0].Message.Body) != "hello-sb-expire" {
		t.Fatalf("expected immediate redelivery after 120ms expiry, got msgs=%+v err=%v", msgs, err)
	}
	_ = svc.CompleteMessage(ctx, msgs[0].LockToken, 0)

	// Session lock must also honor BRIDGE_CHAOS_VISIBILITY_MS (120ms) instead of 60s default.
	if _, err := svc.Backend().EnsureQueue(ctx, servicebus.QueueSeed{
		Name:                "chaos-sess",
		RequiresSession:     true,
		LockDurationSeconds: 60,
		MaxDeliveryCount:    5,
	}); err != nil {
		t.Fatalf("EnsureQueue session: %v", err)
	}
	req1 := httptest.NewRequest(http.MethodPost, "/chaos-sess/sessions/sess-A/lock", nil)
	req1.Header.Set("X-Client-Id", "owner-1")
	rr1 := httptest.NewRecorder()
	p.ServeHTTP(rr1, req1)
	if rr1.Code != http.StatusCreated && rr1.Code != http.StatusOK {
		t.Fatalf("AcquireSessionLock 1: status=%d body=%s", rr1.Code, rr1.Body.String())
	}
	// Second concurrent lock by a different owner within 120ms must be rejected; after 160ms it must succeed.
	req2 := httptest.NewRequest(http.MethodPost, "/chaos-sess/sessions/sess-A/lock", nil)
	req2.Header.Set("X-Client-Id", "owner-2")
	rr2 := httptest.NewRecorder()
	p.ServeHTTP(rr2, req2)
	if rr2.Code == http.StatusCreated || rr2.Code == http.StatusOK {
		t.Fatalf("expected concurrent session lock by owner-2 within 120ms to fail, got %d", rr2.Code)
	}
	time.Sleep(160 * time.Millisecond)
	req3 := httptest.NewRequest(http.MethodPost, "/chaos-sess/sessions/sess-A/lock", nil)
	req3.Header.Set("X-Client-Id", "owner-2")
	rr3 := httptest.NewRecorder()
	p.ServeHTTP(rr3, req3)
	if rr3.Code != http.StatusCreated && rr3.Code != http.StatusOK {
		t.Fatalf("expected session lock to expire after 120ms chaos TTL and re-acquire: status=%d body=%s", rr3.Code, rr3.Body.String())
	}
}

func TestServiceBusNemesis4ModifyAckFaultHook(t *testing.T) {
	t.Setenv("BRIDGE_CHAOS_ENABLE", "")
	pDisabled, _, cleanupDisabled := newTestPipeline(t, true, "")
	if rr := doSBHTTP(t, pDisabled, http.MethodPost, "/_chaos/modify-ack-fault?streak=2", ""); rr.Code == http.StatusOK {
		cleanupDisabled()
		t.Fatal("expected /_chaos/modify-ack-fault disabled when BRIDGE_CHAOS_ENABLE is unset")
	}
	cleanupDisabled()

	t.Setenv("BRIDGE_CHAOS_ENABLE", "true")
	t.Setenv("BRIDGE_CHAOS_RENEW_INTERVAL", "25ms")
	t.Setenv("BRIDGE_CHAOS_EXTEND_DURATION", "120ms")
	t.Setenv("BRIDGE_CHAOS_VISIBILITY_MS", "1500")
	t.Setenv("BRIDGE_CHAOS_TOMBSTONE_TTL", "2s")

	p, svc, cleanup := newTestPipeline(t, true, "")
	defer cleanup()

	ctx := context.Background()
	if _, err := svc.Backend().EnsureQueue(ctx, servicebus.QueueSeed{
		Name:                "nemesis-sb",
		LockDurationSeconds: 30,
		MaxDeliveryCount:    5,
	}); err != nil {
		t.Fatalf("EnsureQueue: %v", err)
	}

	// Streak = 2 survives.
	_, _ = svc.SendMessage(ctx, "nemesis-sb", servicebus.Message{MessageID: "n1", Body: []byte("survive")})
	msgs, err := svc.ReceivePeekLock(ctx, "nemesis-sb", 1, "", 200*time.Millisecond, "")
	if err != nil || len(msgs) != 1 {
		t.Fatalf("ReceivePeekLock 1: %v", err)
	}

	if rr := doSBHTTP(t, p, http.MethodPost, "/_chaos/modify-ack-fault?streak=2", ""); rr.Code != http.StatusOK {
		t.Fatalf("POST /_chaos/modify-ack-fault?streak=2: %d %s", rr.Code, rr.Body.String())
	}

	deadline := time.Now().Add(800 * time.Millisecond)
	for time.Now().Before(deadline) {
		stats := getSBLeaseStats(t, p)
		if stats["injected_errors"].(float64) >= 2 && stats["fault_remaining"].(float64) == 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	stats := getSBLeaseStats(t, p)
	if stats["injected_errors"].(float64) < 2 || stats["evictions"].(float64) != 0 {
		t.Fatalf("expected >=2 injected errors and 0 evictions for streak=2, got %v", stats)
	}
	if got := scrapeSBActiveLeases(t, p); got != 1 {
		t.Fatalf("expected active lease == 1 after streak=2, got %v", got)
	}
	_ = svc.CompleteMessage(ctx, msgs[0].LockToken, 0)

	// Streak = 3 triggers StopReasonRenewalFailed eviction and redelivery.
	_, _ = svc.SendMessage(ctx, "nemesis-sb", servicebus.Message{MessageID: "n2", Body: []byte("evict")})
	msgs, err = svc.ReceivePeekLock(ctx, "nemesis-sb", 1, "", 200*time.Millisecond, "")
	if err != nil || len(msgs) != 1 {
		t.Fatalf("ReceivePeekLock 2: %v", err)
	}
	if rr := doSBHTTP(t, p, http.MethodPost, "/_chaos/modify-ack-fault", `{"streak":3}`); rr.Code != http.StatusOK {
		t.Fatalf("POST /_chaos/modify-ack-fault streak=3: %d %s", rr.Code, rr.Body.String())
	}

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		stats = getSBLeaseStats(t, p)
		if stats["evictions"].(float64) >= 1 && scrapeSBActiveLeases(t, p) == 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	stats = getSBLeaseStats(t, p)
	if stats["evictions"].(float64) < 1 || scrapeSBActiveLeases(t, p) != 0 {
		t.Fatalf("expected eviction and 0 active leases after streak=3, got %v", stats)
	}

	msgs, err = svc.ReceivePeekLock(ctx, "nemesis-sb", 1, "", 200*time.Millisecond, "")
	if err != nil || len(msgs) != 1 || string(msgs[0].Message.Body) != "evict" {
		t.Fatalf("expected redelivery of 'evict', got msgs=%+v err=%v", msgs, err)
	}
	_ = svc.CompleteMessage(ctx, msgs[0].LockToken, 0)
}

type fakeSBPubSubServer struct {
	pubsubpb.UnimplementedPublisherServer
	pubsubpb.UnimplementedSubscriberServer
	mu              sync.Mutex
	topics          map[string]*pubsubpb.Topic
	subs            map[string]*pubsubpb.Subscription
	queued          map[string][]*pubsubpb.PubsubMessage
	inFlight        map[string]map[string]*pubsubpb.PubsubMessage
	modAckReqs      []*pubsubpb.ModifyAckDeadlineRequest
	ackReqs         []*pubsubpb.AcknowledgeRequest
	ackErr          error
	createErr       error
	enforceNotFound bool
	pullDelay       time.Duration
	pullDeadlines   []time.Duration
	pullReturnImm   []bool
	nextID          int
}

func newFakeSBPubSubServer() *fakeSBPubSubServer {
	return &fakeSBPubSubServer{
		topics:   make(map[string]*pubsubpb.Topic),
		subs:     make(map[string]*pubsubpb.Subscription),
		queued:   make(map[string][]*pubsubpb.PubsubMessage),
		inFlight: make(map[string]map[string]*pubsubpb.PubsubMessage),
	}
}

func (f *fakeSBPubSubServer) GetTopic(_ context.Context, req *pubsubpb.GetTopicRequest) (*pubsubpb.Topic, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, ok := f.topics[req.Topic]
	if !ok {
		return nil, status.Error(codes.NotFound, "topic not found")
	}
	return t, nil
}

func (f *fakeSBPubSubServer) CreateTopic(_ context.Context, req *pubsubpb.Topic) (*pubsubpb.Topic, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.createErr != nil {
		return nil, f.createErr
	}
	f.topics[req.Name] = req
	return req, nil
}

func (f *fakeSBPubSubServer) GetSubscription(_ context.Context, req *pubsubpb.GetSubscriptionRequest) (*pubsubpb.Subscription, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.subs[req.Subscription]
	if !ok {
		return nil, status.Error(codes.NotFound, "sub not found")
	}
	return s, nil
}

func (f *fakeSBPubSubServer) CreateSubscription(_ context.Context, req *pubsubpb.Subscription) (*pubsubpb.Subscription, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.createErr != nil {
		return nil, f.createErr
	}
	f.subs[req.Name] = req
	return req, nil
}

func (f *fakeSBPubSubServer) Publish(_ context.Context, req *pubsubpb.PublishRequest) (*pubsubpb.PublishResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.enforceNotFound {
		if _, ok := f.topics[req.Topic]; !ok {
			return nil, status.Error(codes.NotFound, "topic not found")
		}
	}
	var ids []string
	for _, m := range req.Messages {
		f.nextID++
		id := "ps-" + strconv.Itoa(f.nextID)
		cp := &pubsubpb.PubsubMessage{
			MessageId:   id,
			Data:        append([]byte(nil), m.Data...),
			Attributes:  m.Attributes,
			OrderingKey: m.OrderingKey,
		}
		for subName, sub := range f.subs {
			if sub.Topic == req.Topic {
				f.queued[subName] = append(f.queued[subName], cp)
			}
		}
		ids = append(ids, id)
	}
	return &pubsubpb.PublishResponse{MessageIds: ids}, nil
}

func (f *fakeSBPubSubServer) Pull(ctx context.Context, req *pubsubpb.PullRequest) (*pubsubpb.PullResponse, error) {
	f.mu.Lock()
	if dl, ok := ctx.Deadline(); ok {
		f.pullDeadlines = append(f.pullDeadlines, time.Until(dl))
	} else {
		f.pullDeadlines = append(f.pullDeadlines, 0)
	}
	f.pullReturnImm = append(f.pullReturnImm, req.ReturnImmediately)
	delay := f.pullDelay
	enforce := f.enforceNotFound
	_, subExists := f.subs[req.Subscription]
	f.mu.Unlock()

	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, status.FromContextError(ctx.Err()).Err()
		}
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if enforce && !subExists {
		return nil, status.Error(codes.NotFound, "subscription not found")
	}
	q := f.queued[req.Subscription]
	if len(q) == 0 {
		return &pubsubpb.PullResponse{}, nil
	}
	max := int(req.MaxMessages)
	if max <= 0 || max > len(q) {
		max = len(q)
	}
	if f.inFlight[req.Subscription] == nil {
		f.inFlight[req.Subscription] = make(map[string]*pubsubpb.PubsubMessage)
	}
	out := make([]*pubsubpb.ReceivedMessage, 0, max)
	for i := 0; i < max; i++ {
		m := q[i]
		f.nextID++
		ackID := "ack-" + strconv.Itoa(f.nextID)
		f.inFlight[req.Subscription][ackID] = m
		// Simulate Pub/Sub emulator quirk: DeliveryAttempt == 0!
		out = append(out, &pubsubpb.ReceivedMessage{
			AckId:           ackID,
			Message:         m,
			DeliveryAttempt: 0,
		})
	}
	f.queued[req.Subscription] = append([]*pubsubpb.PubsubMessage(nil), q[max:]...)
	return &pubsubpb.PullResponse{ReceivedMessages: out}, nil
}

func (f *fakeSBPubSubServer) Acknowledge(_ context.Context, req *pubsubpb.AcknowledgeRequest) (*emptypb.Empty, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.ackErr != nil {
		return nil, f.ackErr
	}
	f.ackReqs = append(f.ackReqs, req)
	for _, ack := range req.AckIds {
		delete(f.inFlight[req.Subscription], ack)
	}
	return &emptypb.Empty{}, nil
}

func (f *fakeSBPubSubServer) ModifyAckDeadline(_ context.Context, req *pubsubpb.ModifyAckDeadlineRequest) (*emptypb.Empty, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.modAckReqs = append(f.modAckReqs, req)
	if req.AckDeadlineSeconds == 0 {
		for _, ack := range req.AckIds {
			if m, ok := f.inFlight[req.Subscription][ack]; ok {
				delete(f.inFlight[req.Subscription], ack)
				f.queued[req.Subscription] = append(f.queued[req.Subscription], m)
			}
		}
	}
	return &emptypb.Empty{}, nil
}

func TestServiceBusPubSubDLQSubFiveMaxDeliveryAndSubSecondAckClampBypass(t *testing.T) {
	t.Setenv("BRIDGE_CHAOS_ENABLE", "true")
	t.Setenv("BRIDGE_CHAOS_RENEW_INTERVAL", "30ms")
	t.Setenv("BRIDGE_CHAOS_EXTEND_DURATION", "120ms")
	t.Setenv("BRIDGE_CHAOS_VISIBILITY_MS", "200")
	t.Setenv("BRIDGE_CHAOS_TOMBSTONE_TTL", "2s")

	srv := newFakeSBPubSubServer()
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
	cfg := servicebus.Config{
		BridgeName:         "azure-servicebus-chaos-test",
		GCPProjectID:       "demo-proj",
		PubSubEmulatorHost: lis.Addr().String(),
		AuthMode:           auth.AuthModeWorkloadPassthrough,
		MaxSBMessageBytes:  servicebus.DefaultMaxSBMessageBytes,
		Chaos:              servicebus.ChaosConfigFromEnv(),
	}

	drv, err := servicebus.NewPubSubDriver(ctx, cfg)
	if err != nil {
		t.Fatalf("NewPubSubDriver: %v", err)
	}
	svc, err := servicebus.NewService(cfg, drv, nil)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	defer func() {
		_ = svc.LeaseManager().Shutdown(context.Background())
		_ = svc.Close()
	}()

	if _, err := svc.Backend().EnsureQueue(ctx, servicebus.QueueSeed{
		Name:                "dlq-q",
		LockDurationSeconds: 30,
		MaxDeliveryCount:    3,
	}); err != nil {
		t.Fatalf("EnsureQueue: %v", err)
	}

	// Verify DeadLetterPolicy on main Pub/Sub sub is clamped up to Pub/Sub min 5 (not omitted!).
	srv.mu.Lock()
	var mainSub *pubsubpb.Subscription
	for _, s := range srv.subs {
		if s.DeadLetterPolicy != nil {
			mainSub = s
			break
		}
	}
	srv.mu.Unlock()
	if mainSub == nil || mainSub.DeadLetterPolicy == nil {
		t.Fatalf("expected DeadLetterPolicy to be configured for MaxDeliveryCount=3, subs=%+v", srv.subs)
	}
	if mainSub.DeadLetterPolicy.MaxDeliveryAttempts != 5 {
		t.Fatalf("expected Pub/Sub DeadLetterPolicy.MaxDeliveryAttempts == 5, got %d", mainSub.DeadLetterPolicy.MaxDeliveryAttempts)
	}

	if _, err := svc.SendMessage(ctx, "dlq-q", servicebus.Message{
		MessageID: "poison-1",
		Body:      []byte("bad-payload"),
	}); err != nil {
		t.Fatalf("SendMessage: %v", err)
	}

	// Deliver and abandon 3 times (even though fake Pub/Sub reports DeliveryAttempt=0!).
	for attempt := 1; attempt <= 3; attempt++ {
		msgs, err := svc.ReceivePeekLock(ctx, "dlq-q", 1, "", 200*time.Millisecond, "")
		if err != nil || len(msgs) != 1 {
			t.Fatalf("attempt %d ReceivePeekLock: msgs=%+v err=%v", attempt, msgs, err)
		}
		if msgs[0].Message.Properties.DeliveryCount != attempt {
			t.Fatalf("attempt %d DeliveryCount = %d, want %d", attempt, msgs[0].Message.Properties.DeliveryCount, attempt)
		}
		if err := svc.AbandonMessage(ctx, msgs[0].LockToken, 0); err != nil {
			t.Fatalf("attempt %d AbandonMessage: %v", attempt, err)
		}
	}

	// Verify chaos ack deadline bypassed 10s Pub/Sub clamp (sent AckDeadlineSeconds == 1s, not 10s).
	srv.mu.Lock()
	sawSubTenAck := false
	for _, r := range srv.modAckReqs {
		if r.AckDeadlineSeconds > 0 && r.AckDeadlineSeconds < 10 {
			sawSubTenAck = true
			break
		}
	}
	srv.mu.Unlock()
	if !sawSubTenAck {
		t.Fatalf("expected sub-10s ModifyAckDeadline (bypassing 10s clamp in Chaos mode), got %+v", srv.modAckReqs)
	}

	// 4th receive must trigger client-side DLQ interception (attempt 4 > MaxDeliveryCount=3)
	// and move message to $DeadLetterQueue!
	msgs, err := svc.ReceivePeekLock(ctx, "dlq-q", 1, "", 100*time.Millisecond, "")
	if err != nil {
		t.Fatalf("4th ReceivePeekLock: %v", err)
	}
	if len(msgs) != 0 {
		t.Fatalf("expected 0 messages on main queue after exceeding MaxDeliveryCount=3, got %+v", msgs)
	}

	dlqMsgs, err := svc.ReceivePeekLock(ctx, "dlq-q/$DeadLetterQueue", 1, "", 200*time.Millisecond, "")
	if err != nil || len(dlqMsgs) != 1 {
		t.Fatalf("expected poison message in $DeadLetterQueue, got msgs=%+v err=%v", dlqMsgs, err)
	}
	if string(dlqMsgs[0].Message.Body) != "bad-payload" {
		t.Fatalf("unexpected DLQ payload: %q", string(dlqMsgs[0].Message.Body))
	}
	_ = svc.CompleteMessage(ctx, dlqMsgs[0].LockToken, 0)
}

func TestServiceBusPubSubSessionPostDrainRedeliveryAndAckFailure(t *testing.T) {
	srv := newFakeSBPubSubServer()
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
	cfg := servicebus.Config{
		BridgeName:         "azure-servicebus-session-reg-test",
		GCPProjectID:       "demo-proj",
		PubSubEmulatorHost: lis.Addr().String(),
		AuthMode:           auth.AuthModeWorkloadPassthrough,
		MaxSBMessageBytes:  servicebus.DefaultMaxSBMessageBytes,
	}

	drv, err := servicebus.NewPubSubDriver(ctx, cfg)
	if err != nil {
		t.Fatalf("NewPubSubDriver: %v", err)
	}
	svc, err := servicebus.NewService(cfg, drv, nil)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	defer func() {
		_ = svc.LeaseManager().Shutdown(context.Background())
		_ = svc.Close()
	}()

	qMeta, err := svc.Backend().EnsureQueue(ctx, servicebus.QueueSeed{
		Name:                "sess-reg-q",
		RequiresSession:     true,
		LockDurationSeconds: 30,
		MaxDeliveryCount:    5,
	})
	if err != nil {
		t.Fatalf("EnsureQueue: %v", err)
	}
	subPath := "projects/demo-proj/subscriptions/" + qMeta.PubSubSub

	// 1. Send and complete 2 messages on sess-0 so sessionOrder[sess-0] drains completely.
	for _, id := range []string{"sb-1", "sb-2"} {
		if _, err := svc.SendMessage(ctx, "sess-reg-q", servicebus.Message{
			MessageID: id,
			Body:      []byte("body-" + id),
			Properties: servicebus.BrokerProperties{
				SessionId: "sess-0",
			},
		}); err != nil {
			t.Fatalf("SendMessage %s: %v", id, err)
		}
	}

	var firstPubSubMsg *pubsubpb.PubsubMessage
	for _, wantID := range []string{"sb-1", "sb-2"} {
		msgs, err := svc.ReceivePeekLock(ctx, "sess-reg-q", 1, "sess-0", 200*time.Millisecond, "")
		if err != nil || len(msgs) != 1 || msgs[0].Message.MessageID != wantID {
			t.Fatalf("ReceivePeekLock(%s): msgs=%+v err=%v", wantID, msgs, err)
		}
		if wantID == "sb-1" {
			srv.mu.Lock()
			for _, m := range srv.inFlight[subPath] {
				firstPubSubMsg = &pubsubpb.PubsubMessage{
					MessageId:   m.MessageId,
					Data:        append([]byte(nil), m.Data...),
					Attributes:  m.Attributes,
					OrderingKey: m.OrderingKey,
				}
				break
			}
			srv.mu.Unlock()
		}
		if err := svc.CompleteMessage(ctx, msgs[0].LockToken, 0); err != nil {
			t.Fatalf("CompleteMessage(%s): %v", wantID, err)
		}
	}

	if firstPubSubMsg == nil {
		t.Fatal("failed to capture first Pub/Sub message")
	}

	// Re-inject stale sb-1 while pulling for a DIFFERENT session ("sess-other"):
	// cross-session path must auto-ack stale sb-1 rather than buffering it into sessionBuf!
	srv.mu.Lock()
	acksBefore := len(srv.ackReqs)
	srv.queued[subPath] = append(srv.queued[subPath], firstPubSubMsg)
	srv.mu.Unlock()

	otherMsgs, err := svc.ReceivePeekLock(ctx, "sess-reg-q", 1, "sess-other", 20*time.Millisecond, "")
	if err != nil || len(otherMsgs) != 0 {
		t.Fatalf("expected 0 messages for sess-other, got msgs=%+v err=%v", otherMsgs, err)
	}
	srv.mu.Lock()
	acksAfterCross := len(srv.ackReqs)
	srv.mu.Unlock()
	if acksAfterCross <= acksBefore {
		t.Fatalf("expected stale cross-session redelivery to be auto-acked, acks before=%d after=%d", acksBefore, acksAfterCross)
	}

	// Re-inject stale sb-1 and pull directly for drained "sess-0":
	// checkSessionOrderLocked must check sessionSeen BEFORE len(ord)==0, auto-ack it, and return 0 messages!
	srv.mu.Lock()
	srv.queued[subPath] = append(srv.queued[subPath], firstPubSubMsg)
	srv.mu.Unlock()

	drainedMsgs, err := svc.ReceivePeekLock(ctx, "sess-reg-q", 1, "sess-0", 20*time.Millisecond, "")
	if err != nil || len(drainedMsgs) != 0 {
		t.Fatalf("expected 0 messages for drained sess-0 on stale redelivery, got msgs=%+v err=%v", drainedMsgs, err)
	}
	srv.mu.Lock()
	acksAfterDrained := len(srv.ackReqs)
	srv.mu.Unlock()
	if acksAfterDrained <= acksAfterCross {
		t.Fatalf("expected stale drained-session redelivery to be auto-acked, acks before=%d after=%d", acksAfterCross, acksAfterDrained)
	}

	// 2. Acknowledge failure must preserve sessionOrder & attempts so message is NOT silently dropped on redelivery.
	if _, err := svc.SendMessage(ctx, "sess-reg-q", servicebus.Message{
		MessageID: "sb-ack-fail",
		Body:      []byte("must-not-drop"),
		Properties: servicebus.BrokerProperties{
			SessionId: "sess-ack",
		},
	}); err != nil {
		t.Fatalf("SendMessage sb-ack-fail: %v", err)
	}
	gotAckFail, err := svc.ReceivePeekLock(ctx, "sess-reg-q", 1, "sess-ack", 200*time.Millisecond, "")
	if err != nil || len(gotAckFail) != 1 || gotAckFail[0].Message.MessageID != "sb-ack-fail" {
		t.Fatalf("ReceivePeekLock(sb-ack-fail): msgs=%+v err=%v", gotAckFail, err)
	}

	var failPubSubMsg *pubsubpb.PubsubMessage
	srv.mu.Lock()
	for _, m := range srv.inFlight[subPath] {
		failPubSubMsg = &pubsubpb.PubsubMessage{
			MessageId:   m.MessageId,
			Data:        append([]byte(nil), m.Data...),
			Attributes:  m.Attributes,
			OrderingKey: m.OrderingKey,
		}
		break
	}
	srv.ackErr = status.Error(codes.Internal, "injected transient ack error")
	srv.mu.Unlock()

	if err := svc.CompleteMessage(ctx, gotAckFail[0].LockToken, 0); err == nil {
		t.Fatal("expected CompleteMessage to return error when Pub/Sub Acknowledge fails")
	}

	// Restore Acknowledge and simulate Pub/Sub redelivery of the unacked message.
	srv.mu.Lock()
	srv.ackErr = nil
	if failPubSubMsg != nil {
		srv.queued[subPath] = append(srv.queued[subPath], failPubSubMsg)
	}
	srv.mu.Unlock()

	redelivered, err := svc.ReceivePeekLock(ctx, "sess-reg-q", 1, "sess-ack", 200*time.Millisecond, "")
	if err != nil || len(redelivered) != 1 || redelivered[0].Message.MessageID != "sb-ack-fail" {
		t.Fatalf("expected redelivery of sb-ack-fail after failed Acknowledge, got msgs=%+v err=%v", redelivered, err)
	}
	if redelivered[0].Message.Properties.DeliveryCount < 2 {
		t.Fatalf("expected DeliveryCount >= 2 after failed Acknowledge preservation, got %d", redelivered[0].Message.Properties.DeliveryCount)
	}
	if err := svc.CompleteMessage(ctx, redelivered[0].LockToken, 0); err != nil {
		t.Fatalf("CompleteMessage retry: %v", err)
	}
}

func TestServiceBusPubSubPullLongWaitDoesNotTruncateDeadline(t *testing.T) {
	srv := newFakeSBPubSubServer()
	srv.pullDelay = 400 * time.Millisecond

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
	cfg := servicebus.Config{
		BridgeName:         "azure-servicebus-pull-deadline-test",
		GCPProjectID:       "demo-proj",
		PubSubEmulatorHost: lis.Addr().String(),
		AuthMode:           auth.AuthModeWorkloadPassthrough,
		MaxSBMessageBytes:  servicebus.DefaultMaxSBMessageBytes,
	}
	drv, err := servicebus.NewPubSubDriver(ctx, cfg)
	if err != nil {
		t.Fatalf("NewPubSubDriver: %v", err)
	}
	defer func() { _ = drv.Close() }()

	if _, err := drv.EnsureQueue(ctx, servicebus.QueueSeed{Name: "longpoll-q"}); err != nil {
		t.Fatalf("EnsureQueue: %v", err)
	}
	if _, err := drv.Publish(ctx, "longpoll-q", servicebus.Message{
		MessageID: "lp-1",
		Body:      []byte("hello-longpoll"),
	}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	target := servicebus.ParseEntityTarget("longpoll-q")
	pulled, err := drv.Pull(ctx, target, 1, "", 5*time.Second)
	if err != nil || len(pulled) != 1 || string(pulled[0].Message.Body) != "hello-longpoll" {
		t.Fatalf("Pull(wait=5s) with 400ms RPC delay failed: pulled=%+v err=%v", pulled, err)
	}

	// Zero-wait pull must use ReturnImmediately=true and >= 500ms (1s) RPC budget.
	srv.mu.Lock()
	srv.pullDelay = 0
	srv.mu.Unlock()
	empty, err := drv.Pull(ctx, target, 1, "", 0)
	if err != nil || len(empty) != 0 {
		t.Fatalf("Pull(wait=0) = (%+v, %v), want empty nil", empty, err)
	}

	srv.mu.Lock()
	defer srv.mu.Unlock()
	if len(srv.pullDeadlines) != 2 {
		t.Fatalf("expected 2 Pull RPCs, got %d (%v)", len(srv.pullDeadlines), srv.pullDeadlines)
	}
	if srv.pullDeadlines[0] < 2*time.Second {
		t.Fatalf("Pull(wait=5s) truncated RPC deadline to %v (< 2s)", srv.pullDeadlines[0])
	}
	if srv.pullReturnImm[0] {
		t.Fatalf("Pull(wait=5s) unexpectedly set ReturnImmediately=true")
	}
	if srv.pullDeadlines[1] <= 300*time.Millisecond {
		t.Fatalf("Pull(wait=0) RPC deadline too short: %v", srv.pullDeadlines[1])
	}
	if !srv.pullReturnImm[1] {
		t.Fatalf("Pull(wait=0) expected ReturnImmediately=true")
	}
}

func TestServiceBusPubSubLazyRecoveryAfterSeedFailure(t *testing.T) {
	srv := newFakeSBPubSubServer()
	srv.enforceNotFound = true
	srv.createErr = status.Error(codes.Unavailable, "startup timeout")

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
	cfg := servicebus.Config{
		BridgeName:         "azure-servicebus-lazy-seed-test",
		GCPProjectID:       "demo-proj",
		PubSubEmulatorHost: lis.Addr().String(),
		AuthMode:           auth.AuthModeWorkloadPassthrough,
		MaxSBMessageBytes:  servicebus.DefaultMaxSBMessageBytes,
		SeedQueues:         []servicebus.QueueSeed{{Name: "lazy-q"}},
		SeedTopics: []servicebus.TopicSeed{{
			Name:          "lazy-t",
			Subscriptions: []servicebus.SubscriptionSeed{{Name: "sub1"}},
		}},
	}
	drv, err := servicebus.NewPubSubDriver(ctx, cfg)
	if err != nil {
		t.Fatalf("NewPubSubDriver: %v", err)
	}
	defer func() { _ = drv.Close() }()

	// Simulate Pub/Sub becoming available after startup seedCtx failed.
	srv.mu.Lock()
	srv.createErr = nil
	srv.mu.Unlock()

	if _, err := drv.PublishBatch(ctx, "lazy-q", []servicebus.Message{{MessageID: "lq-1", Body: []byte("q-ok")}}); err != nil {
		t.Fatalf("PublishBatch(lazy-q) failed lazy recovery: %v", err)
	}
	qPulled, err := drv.Pull(ctx, servicebus.ParseEntityTarget("lazy-q"), 1, "", time.Second)
	if err != nil || len(qPulled) != 1 || string(qPulled[0].Message.Body) != "q-ok" {
		t.Fatalf("Pull(lazy-q) = (%+v, %v), want q-ok", qPulled, err)
	}

	// Simulate subscription deleted/missing on Pub/Sub even before Pull, then lazily recreated on Pull.
	if _, err := drv.PublishBatch(ctx, "lazy-t", []servicebus.Message{{MessageID: "lt-1", Body: []byte("t-ok")}}); err != nil {
		t.Fatalf("PublishBatch(lazy-t) failed lazy recovery: %v", err)
	}
	tPulled, err := drv.Pull(ctx, servicebus.ParseEntityTarget("lazy-t/Subscriptions/sub1"), 1, "", time.Second)
	if err != nil || len(tPulled) != 1 || string(tPulled[0].Message.Body) != "t-ok" {
		t.Fatalf("Pull(lazy-t/Subscriptions/sub1) = (%+v, %v), want t-ok", tPulled, err)
	}

	// Unregistered entities must still fail with ErrEntityNotFound.
	if _, err := drv.Pull(ctx, servicebus.ParseEntityTarget("unknown-q"), 1, "", 0); !errors.Is(err, servicebus.ErrEntityNotFound) {
		t.Fatalf("Pull(unknown-q) err = %v, want ErrEntityNotFound", err)
	}
}

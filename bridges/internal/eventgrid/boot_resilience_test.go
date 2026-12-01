package eventgrid

import (
	"context"
	"net"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

type stubPubSubDriver struct {
	*MemoryDriver

	mu           sync.Mutex
	ensureDelay  time.Duration
	ensureErr    error
	topicCalls   atomic.Int32
	subCalls     atomic.Int32
	firstAttempt chan struct{}
	attemptOnce  sync.Once
	closed       atomic.Bool
}

func newStubPubSubDriver(delay time.Duration, err error) *stubPubSubDriver {
	return &stubPubSubDriver{
		MemoryDriver: NewMemoryDriver(),
		ensureDelay:  delay,
		ensureErr:    err,
		firstAttempt: make(chan struct{}),
	}
}

func (s *stubPubSubDriver) BackendName() string { return "pubsub" }

func (s *stubPubSubDriver) Close() error {
	s.closed.Store(true)
	return s.MemoryDriver.Close()
}

func (s *stubPubSubDriver) setEnsureErr(err error) {
	s.mu.Lock()
	s.ensureErr = err
	s.mu.Unlock()
}

func (s *stubPubSubDriver) waitOrFail(ctx context.Context) error {
	s.attemptOnce.Do(func() { close(s.firstAttempt) })
	s.mu.Lock()
	delay := s.ensureDelay
	err := s.ensureErr
	s.mu.Unlock()
	if delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return err
}

func (s *stubPubSubDriver) EnsureTopic(ctx context.Context, topicShort string) error {
	s.topicCalls.Add(1)
	if err := s.waitOrFail(ctx); err != nil {
		return err
	}
	return s.MemoryDriver.EnsureTopic(ctx, topicShort)
}

func (s *stubPubSubDriver) EnsureSubscription(ctx context.Context, topicShort, subShort string, ackSecs int32, dlqTopicShort string, maxDeliv int32, psFilter string, localFilter *SubscriptionFilter, domainTopicFilter string) error {
	s.subCalls.Add(1)
	if err := s.waitOrFail(ctx); err != nil {
		return err
	}
	return s.MemoryDriver.EnsureSubscription(ctx, topicShort, subShort, ackSecs, dlqTopicShort, maxDeliv, psFilter, localFilter, domainTopicFilter)
}

func startReadyTestServer(t *testing.T, egCfg Config, backend *Backend) (string, func()) {
	t.Helper()
	ctx := t.Context()

	tel, err := telemetry.Init(ctx, telemetry.Config{
		ServiceName: "azure-eventgrid",
		BridgeName:  "azure-eventgrid",
	})
	if err != nil {
		t.Fatalf("telemetry.Init: %v", err)
	}
	tel.Readiness.Register("backend", func(checkCtx context.Context) error {
		return egCfg.HealthCheck(checkCtx)
	})

	h := NewHandler(egCfg, backend)
	authenticator, err := auth.NewAuthenticator(auth.AuthenticatorConfig{
		Mode:                auth.AuthModeWorkloadPassthrough,
		AllowActorTokenOnly: true,
	})
	if err != nil {
		_ = tel.Shutdown(context.Background())
		t.Fatalf("NewAuthenticator: %v", err)
	}

	coreCfg := bridgecore.Config{
		BridgeName:      "azure-eventgrid",
		ListenAddr:      "127.0.0.1:0",
		AuthMode:        auth.AuthModeWorkloadPassthrough,
		SchemaMode:      codec.SchemaModeBilingualNative,
		ShutdownTimeout: 5 * time.Second,
		CPGuard:         cpguard.Config{AutoProvisionDev: false, TerraformModule: "//terraform/modules/azure-eventgrid"},
	}
	pipe, err := bridgecore.NewPipeline(ctx, bridgecore.PipelineOptions{
		Config:               coreCfg,
		Telemetry:            tel,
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
		_ = tel.Shutdown(context.Background())
		t.Fatalf("NewPipeline: %v", err)
	}
	srv, err := bridgecore.NewServer(bridgecore.ServerOptions{
		Pipeline:        pipe,
		ShutdownTimeout: 5 * time.Second,
	})
	if err != nil {
		_ = tel.Shutdown(context.Background())
		t.Fatalf("NewServer: %v", err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = tel.Shutdown(context.Background())
		t.Fatalf("net.Listen: %v", err)
	}
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve(ln)
	}()
	var once sync.Once
	shutdown := func() {
		once.Do(func() {
			shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = srv.Shutdown(shutCtx)
			<-serveDone
		})
	}
	t.Cleanup(shutdown)
	return "http://" + ln.Addr().String(), shutdown
}

func waitForGoroutineReturn(t *testing.T, baseline int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		runtime.Gosched()
		if runtime.NumGoroutine() <= baseline {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	if cur := runtime.NumGoroutine(); cur > baseline {
		t.Fatalf("goroutine count did not return to baseline: got %d, baseline %d", cur, baseline)
	}
}

func TestNewBackendNonBlockingWithSlowBlockingDriver(t *testing.T) {
	baseline := runtime.NumGoroutine()
	drv := newStubPubSubDriver(15*time.Second, nil)

	topics, domains := DefaultE2ESeedTopology()
	cfg := Config{
		BridgeName:       "azure-eventgrid",
		TerraformModule:  "//terraform/modules/azure-eventgrid",
		ListenAddr:       "127.0.0.1:0",
		AuthMode:         auth.AuthModeWorkloadPassthrough,
		GCPProjectID:     "demo-proj",
		GCPRegion:        "us-central1",
		SchemaMode:       codec.SchemaModeBilingualNative,
		MaxEventBytes:    DefaultMaxEventBytes,
		DefaultTopicName: DefaultTopicName,
		SeedE2ETopology:  true,
		SeedTopics:       topics,
		SeedDomains:      domains,
	}

	start := time.Now()
	backend, err := NewBackend(context.Background(), cfg, drv)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("NewBackend failed with slow driver: %v", err)
	}
	if elapsed >= 500*time.Millisecond {
		_ = backend.Close(context.Background())
		t.Fatalf("NewBackend blocked for %v (>= 500ms) on slow driver", elapsed)
	}

	// Wait until background seeding has actually entered the slow stub.
	select {
	case <-drv.firstAttempt:
	case <-time.After(time.Second):
		_ = backend.Close(context.Background())
		t.Fatal("background seeding did not start within 1s")
	}

	// Seeded topology must be registered synchronously in-memory right away.
	for _, topicName := range []string{"orders-topic", "orders-ns", "tenant-alpha", "tenant-beta"} {
		if !backend.TopicExists(topicName) {
			_ = backend.Close(context.Background())
			t.Fatalf("expected seeded topic %q to exist in memory immediately", topicName)
		}
	}
	if !backend.DomainExists("orders-domain") {
		_ = backend.Close(context.Background())
		t.Fatal("expected seeded domain orders-domain to exist in memory immediately")
	}
	if !backend.SubscriptionExists("orders-ns", "orders-pull-sub") || !backend.SubscriptionExists("tenant-alpha", "orders-pull-sub") {
		_ = backend.Close(context.Background())
		t.Fatal("expected seeded subscriptions to exist in memory immediately")
	}

	// bridgecore.Server /healthz/ready must respond 200 immediately while background seed is still blocked.
	baseURL, stopSrv := startReadyTestServer(t, cfg, backend)
	httpClient := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err := httpClient.Get(baseURL + "/healthz/ready")
	if err != nil {
		stopSrv()
		_ = backend.Close(context.Background())
		t.Fatalf("GET /healthz/ready failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		stopSrv()
		_ = backend.Close(context.Background())
		t.Fatalf("GET /healthz/ready = %d, want 200", resp.StatusCode)
	}

	closeStart := time.Now()
	if err := backend.Close(context.Background()); err != nil {
		stopSrv()
		t.Fatalf("backend.Close: %v", err)
	}
	if closeElapsed := time.Since(closeStart); closeElapsed >= time.Second {
		stopSrv()
		t.Fatalf("backend.Close took %v (>= 1s) cancelling 15s blocked seed", closeElapsed)
	}
	if !drv.closed.Load() {
		stopSrv()
		t.Fatal("expected driver.Close() to be called")
	}
	stopSrv()
	waitForGoroutineReturn(t, baseline)
}

func TestNewBackendResilientToFailingDriverAndLazyProvisioning(t *testing.T) {
	baseline := runtime.NumGoroutine()
	for _, initErr := range []error{
		status.Error(codes.Unavailable, "pubsub unavailable"),
		context.DeadlineExceeded,
	} {
		t.Run(initErr.Error(), func(t *testing.T) {
			drv := newStubPubSubDriver(0, initErr)
			topics, domains := DefaultE2ESeedTopology()
			cfg := Config{
				BridgeName:       "azure-eventgrid",
				TerraformModule:  "//terraform/modules/azure-eventgrid",
				ListenAddr:       "127.0.0.1:0",
				AuthMode:         auth.AuthModeWorkloadPassthrough,
				GCPProjectID:     "demo-proj",
				GCPRegion:        "us-central1",
				SchemaMode:       codec.SchemaModeBilingualNative,
				MaxEventBytes:    DefaultMaxEventBytes,
				DefaultTopicName: DefaultTopicName,
				SeedE2ETopology:  true,
				SeedTopics:       topics,
				SeedDomains:      domains,
			}

			start := time.Now()
			backend, err := NewBackend(context.Background(), cfg, drv)
			elapsed := time.Since(start)
			if err != nil {
				t.Fatalf("NewBackend failed on %v: %v", initErr, err)
			}
			if elapsed >= 500*time.Millisecond {
				_ = backend.Close(context.Background())
				t.Fatalf("NewBackend took %v (>= 500ms)", elapsed)
			}

			select {
			case <-drv.firstAttempt:
			case <-time.After(time.Second):
				_ = backend.Close(context.Background())
				t.Fatal("background seed did not run")
			}

			baseURL, stopSrv := startReadyTestServer(t, cfg, backend)
			httpClient := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
			resp, err := httpClient.Get(baseURL + "/healthz/ready")
			if err != nil {
				stopSrv()
				_ = backend.Close(context.Background())
				t.Fatalf("GET /healthz/ready failed: %v", err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				stopSrv()
				_ = backend.Close(context.Background())
				t.Fatalf("GET /healthz/ready = %d, want 200", resp.StatusCode)
			}

			// Wait for background seed goroutine to finish its failing pass before testing recovery.
			time.Sleep(50 * time.Millisecond)

			// While driver is still failing, lazy provisioning on Publish fails with 503 (not 404).
			reqFail, err := http.NewRequest(http.MethodPost, baseURL+"/topics/orders-ns:publish?api-version=2024-06-01",
				strings.NewReader(`[{"specversion":"1.0","id":"ev-fail","source":"/s","type":"T","data":{"ok":1}}]`))
			if err != nil {
				stopSrv()
				_ = backend.Close(context.Background())
				t.Fatal(err)
			}
			reqFail.Header.Set("Content-Type", "application/cloudevents-batch+json")
			respFail, err := httpClient.Do(reqFail)
			if err != nil {
				stopSrv()
				_ = backend.Close(context.Background())
				t.Fatal(err)
			}
			_ = respFail.Body.Close()
			if respFail.StatusCode != http.StatusServiceUnavailable {
				stopSrv()
				_ = backend.Close(context.Background())
				t.Fatalf("Publish while driver failing = %d, want 503", respFail.StatusCode)
			}

			// Recover driver: control-plane GET + Publish + Receive + Domain Publish must lazily provision idempotently.
			drv.setEnsureErr(nil)

			respCP, err := httpClient.Get(baseURL + "/topics/orders-ns/eventsubscriptions/orders-pull-sub?api-version=2024-06-01")
			if err != nil {
				stopSrv()
				_ = backend.Close(context.Background())
				t.Fatal(err)
			}
			_ = respCP.Body.Close()
			if respCP.StatusCode != http.StatusOK {
				stopSrv()
				_ = backend.Close(context.Background())
				t.Fatalf("GET seeded subscription after driver recovery = %d, want 200", respCP.StatusCode)
			}

			if err := backend.PublishTopicEvents(context.Background(), "orders-ns", []CloudEvent{{
				SpecVersion: "1.0",
				ID:          "lazy-ns-1",
				Source:      "/orders",
				Type:        "com.acme.order",
				Subject:     "/orders/us/1",
				Data:        map[string]any{"amount": 250},
			}}, ForwardAuthHeaders{}); err != nil {
				stopSrv()
				_ = backend.Close(context.Background())
				t.Fatalf("PublishTopicEvents after recovery: %v", err)
			}

			// Subsequent Publish must not call EnsureTopic/EnsureSubscription again for already-provisioned resources.
			topicCallsBefore := drv.topicCalls.Load()
			subCallsBefore := drv.subCalls.Load()
			if err := backend.PublishTopicEvents(context.Background(), "orders-ns", []CloudEvent{{
				SpecVersion: "1.0",
				ID:          "lazy-ns-2",
				Source:      "/orders",
				Type:        "com.acme.order",
				Subject:     "/orders/us/2",
				Data:        map[string]any{"amount": 300},
			}}, ForwardAuthHeaders{}); err != nil {
				stopSrv()
				_ = backend.Close(context.Background())
				t.Fatalf("second PublishTopicEvents: %v", err)
			}
			if drv.topicCalls.Load() != topicCallsBefore || drv.subCalls.Load() != subCallsBefore {
				stopSrv()
				_ = backend.Close(context.Background())
				t.Fatalf("expected idempotent lazy provisioning (no extra Ensure calls): topic %d->%d sub %d->%d",
					topicCallsBefore, drv.topicCalls.Load(), subCallsBefore, drv.subCalls.Load())
			}

			rcv, err := backend.Receive(context.Background(), "orders-ns", "orders-pull-sub", 10, 0)
			if err != nil || len(rcv.Value) != 2 {
				stopSrv()
				_ = backend.Close(context.Background())
				t.Fatalf("Receive after recovery = (%+v, %v), want 2 events", rcv.Value, err)
			}

			// Seeded domain topic lazy provisioning (tenant-alpha).
			if err := backend.PublishDomainEvents(context.Background(), "orders-domain", []CloudEvent{{
				SpecVersion: "1.0",
				ID:          "lazy-dom-1",
				Source:      "/domains/orders-domain",
				Type:        "T",
				Data:        map[string]any{"x": 1},
				Extensions:  map[string]any{"egdomaintopic": "tenant-alpha"},
			}}, ForwardAuthHeaders{}); err != nil {
				stopSrv()
				_ = backend.Close(context.Background())
				t.Fatalf("PublishDomainEvents after recovery: %v", err)
			}
			domRcv, err := backend.Receive(context.Background(), "tenant-alpha", "orders-pull-sub", 10, 0)
			if err != nil || len(domRcv.Value) != 1 || domRcv.Value[0].Event.ID != "lazy-dom-1" {
				stopSrv()
				_ = backend.Close(context.Background())
				t.Fatalf("domain Receive after recovery = (%+v, %v)", domRcv.Value, err)
			}

			stopSrv()
			if err := backend.Close(context.Background()); err != nil {
				t.Fatalf("backend.Close: %v", err)
			}
		})
	}
	waitForGoroutineReturn(t, baseline)
}

func TestNewBackendContextCancelStopsBackgroundSeeding(t *testing.T) {
	baseline := runtime.NumGoroutine()
	drv := newStubPubSubDriver(15*time.Second, nil)
	topics, domains := DefaultE2ESeedTopology()
	cfg := Config{
		BridgeName:       "azure-eventgrid",
		GCPProjectID:     "demo-proj",
		GCPRegion:        "us-central1",
		SchemaMode:       codec.SchemaModeBilingualNative,
		MaxEventBytes:    DefaultMaxEventBytes,
		DefaultTopicName: DefaultTopicName,
		SeedE2ETopology:  true,
		SeedTopics:       topics,
		SeedDomains:      domains,
	}

	ctx, cancel := context.WithCancel(context.Background())
	backend, err := NewBackend(ctx, cfg, drv)
	if err != nil {
		cancel()
		t.Fatalf("NewBackend: %v", err)
	}
	select {
	case <-drv.firstAttempt:
	case <-time.After(time.Second):
		cancel()
		_ = backend.Close(context.Background())
		t.Fatal("background seeding did not start")
	}

	cancel()
	if err := backend.Close(context.Background()); err != nil {
		t.Fatalf("backend.Close: %v", err)
	}
	waitForGoroutineReturn(t, baseline)
}

type fakeEGPubSubServer struct {
	pubsubpb.UnimplementedPublisherServer
	pubsubpb.UnimplementedSubscriberServer
	mu            sync.Mutex
	pullReturnImm []bool
	pullDeadlines []time.Duration
	queued        []*pubsubpb.PubsubMessage
}

func (f *fakeEGPubSubServer) CreateTopic(_ context.Context, req *pubsubpb.Topic) (*pubsubpb.Topic, error) {
	return req, nil
}

func (f *fakeEGPubSubServer) CreateSubscription(_ context.Context, req *pubsubpb.Subscription) (*pubsubpb.Subscription, error) {
	return req, nil
}

func (f *fakeEGPubSubServer) Publish(_ context.Context, req *pubsubpb.PublishRequest) (*pubsubpb.PublishResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, m := range req.Messages {
		f.queued = append(f.queued, &pubsubpb.PubsubMessage{
			MessageId:  "eg-ps-1",
			Data:       append([]byte(nil), m.Data...),
			Attributes: m.Attributes,
		})
	}
	return &pubsubpb.PublishResponse{MessageIds: []string{"eg-ps-1"}}, nil
}

func (f *fakeEGPubSubServer) Pull(ctx context.Context, req *pubsubpb.PullRequest) (*pubsubpb.PullResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pullReturnImm = append(f.pullReturnImm, req.ReturnImmediately)
	if dl, ok := ctx.Deadline(); ok {
		f.pullDeadlines = append(f.pullDeadlines, time.Until(dl))
	} else {
		f.pullDeadlines = append(f.pullDeadlines, 0)
	}
	if len(f.queued) == 0 {
		return &pubsubpb.PullResponse{}, nil
	}
	m := f.queued[0]
	f.queued = f.queued[1:]
	return &pubsubpb.PullResponse{
		ReceivedMessages: []*pubsubpb.ReceivedMessage{{
			AckId:   "ack-1",
			Message: m,
		}},
	}, nil
}

func TestPubSubDriverPullLongPollReturnImmediatelyAndTimeout(t *testing.T) {
	srv := &fakeEGPubSubServer{}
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
		GCPProjectID:       "demo-proj",
		PubSubEmulatorHost: lis.Addr().String(),
	})
	if err != nil {
		t.Fatalf("NewPubSubDriver: %v", err)
	}
	defer func() { _ = drv.Close() }()

	if err := drv.EnsureSubscription(ctx, "eg-orders-ns", "eg-orders-ns--orders-pull-sub", 60, "", 0, "", nil, ""); err != nil {
		t.Fatalf("EnsureSubscription: %v", err)
	}
	if err := drv.Publish(ctx, "eg-orders-ns", CloudEvent{
		SpecVersion: "1.0",
		ID:          "ev-longpoll-1",
		Source:      "/orders",
		Type:        "com.example.order",
	}, nil); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	events, err := drv.Pull(ctx, "eg-orders-ns--orders-pull-sub", 1, 3*time.Second)
	if err != nil || len(events) != 1 || events[0].Event.ID != "ev-longpoll-1" {
		t.Fatalf("Pull(maxWait=3s) = (%+v, %v), want ev-longpoll-1", events, err)
	}

	empty, err := drv.Pull(ctx, "eg-orders-ns--orders-pull-sub", 1, 0)
	if err != nil || len(empty) != 0 {
		t.Fatalf("Pull(maxWait=0) = (%+v, %v), want empty", empty, err)
	}

	srv.mu.Lock()
	defer srv.mu.Unlock()
	if len(srv.pullReturnImm) != 2 {
		t.Fatalf("expected 2 Pull RPCs, got %d", len(srv.pullReturnImm))
	}
	if srv.pullReturnImm[0] {
		t.Fatal("Pull(maxWait=3s) must set ReturnImmediately=false")
	}
	if srv.pullDeadlines[0] <= 2*time.Second {
		t.Fatalf("Pull(maxWait=3s) deadline = %v, want > 2s (up to min(rem, 5s))", srv.pullDeadlines[0])
	}
	if !srv.pullReturnImm[1] {
		t.Fatal("Pull(maxWait=0) must set ReturnImmediately=true")
	}
}

package azeventhubs

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	pubsub "cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"github.com/mdhedley/gcp-migration-bridges/sdks/go/core"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type fakePubSubServer struct {
	pubsubpb.UnimplementedPublisherServer
	pubsubpb.UnimplementedSubscriberServer

	mu      sync.Mutex
	reasons []string
	seeks   []*pubsubpb.SeekRequest
	acks    []*pubsubpb.AcknowledgeRequest
	msgs    []*pubsubpb.PubsubMessage
	seq     int
}

func (s *fakePubSubServer) captureReason(ctx context.Context) {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if vals := md.Get(core.MetadataRequestReason); len(vals) > 0 {
			s.reasons = append(s.reasons, vals[0])
		}
	}
}

func (s *fakePubSubServer) Publish(ctx context.Context, req *pubsubpb.PublishRequest) (*pubsubpb.PublishResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.captureReason(ctx)
	ids := make([]string, 0, len(req.Messages))
	for _, m := range req.Messages {
		s.seq++
		m.MessageId = fmt.Sprintf("mid-%d", s.seq)
		m.PublishTime = timestamppb.Now()
		s.msgs = append(s.msgs, m)
		ids = append(ids, m.MessageId)
	}
	return &pubsubpb.PublishResponse{MessageIds: ids}, nil
}

func (s *fakePubSubServer) Seek(ctx context.Context, req *pubsubpb.SeekRequest) (*pubsubpb.SeekResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.captureReason(ctx)
	s.seeks = append(s.seeks, req)
	return &pubsubpb.SeekResponse{}, nil
}

func (s *fakePubSubServer) Pull(ctx context.Context, req *pubsubpb.PullRequest) (*pubsubpb.PullResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.captureReason(ctx)
	out := make([]*pubsubpb.ReceivedMessage, 0, len(s.msgs))
	for i, m := range s.msgs {
		out = append(out, &pubsubpb.ReceivedMessage{
			AckId:   fmt.Sprintf("ack-%d", i+1),
			Message: m,
		})
	}
	return &pubsubpb.PullResponse{ReceivedMessages: out}, nil
}

func (s *fakePubSubServer) Acknowledge(ctx context.Context, req *pubsubpb.AcknowledgeRequest) (*emptypb.Empty, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.captureReason(ctx)
	s.acks = append(s.acks, req)
	return &emptypb.Empty{}, nil
}

func TestEmulatorEnvAndIdempotentClose(t *testing.T) {
	t.Setenv("PUBSUB_EMULATOR_HOST", "http://127.0.0.1:18085")
	c, err := NewClient(context.Background(), ClientOptions{
		ProjectID: "proj-go-eh",
	})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	if c.Native() == nil {
		t.Fatal("expected Native non-nil")
	}
	if err := c.Close(); err != nil {
		t.Fatalf("first Close failed: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second Close failed: %v", err)
	}
}

func TestLiveFakePubSubRoundTripAuditSeekAndErrors(t *testing.T) {
	ctx := context.Background()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	fake := &fakePubSubServer{}
	srv := grpc.NewServer()
	pubsubpb.RegisterPublisherServer(srv, fake)
	pubsubpb.RegisterSubscriberServer(srv, fake)
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc dial: %v", err)
	}
	defer conn.Close()

	ps, err := pubsub.NewClient(ctx, "proj-go-eh", option.WithGRPCConn(conn))
	if err != nil {
		t.Fatalf("pubsub client: %v", err)
	}
	defer ps.Close()

	base, err := NewClient(ctx, ClientOptions{
		ProjectID:    "proj-go-eh",
		EventHubName: "telemetry",
		PubSubClient: ps,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	scoped := base.ForAuditActor(core.AuditActor{
		Actor:     "eh-go@corp.com",
		OIDCToken: "secret-go-jwt",
	})
	// Closing a clone must not close parent's Pub/Sub client
	if err := scoped.Close(); err != nil {
		t.Fatalf("clone Close: %v", err)
	}

	subDef, err := scoped.SubscriptionPath("telemetry", "$Default", "0")
	if err != nil || subDef != "projects/proj-go-eh/subscriptions/eh-telemetry-cg-default-p0" {
		t.Fatalf("unexpected $Default SubscriptionPath: %q err=%v", subDef, err)
	}
	subCustom, err := scoped.SubscriptionPath("telemetry", "$Custom", "2")
	if err != nil || subCustom != "projects/proj-go-eh/subscriptions/eh-telemetry-cg-custom-p2" {
		t.Fatalf("unexpected $Custom SubscriptionPath: %q err=%v", subCustom, err)
	}

	batch, err := scoped.NewEventDataBatch("", "", "sensor-1", 0)
	if err != nil {
		t.Fatalf("NewEventDataBatch: %v", err)
	}
	if err := batch.TryAdd(EventData{
		Body:          []byte(`{"temp":73.2}`),
		MessageID:     "m-1",
		ContentType:   "application/json",
		CorrelationID: "c-1",
		Properties:    map[string]string{"site": "aus"},
	}); err != nil {
		t.Fatalf("TryAdd: %v", err)
	}
	if err := batch.TryAdd(EventData{Body: make([]byte, DefaultMaxBatchBytes)}); !errors.Is(err, ErrMessageSizeExceeded) {
		t.Fatalf("expected ErrMessageSizeExceeded, got %v", err)
	}

	ids, err := scoped.SendBatch(ctx, batch)
	if err != nil {
		t.Fatalf("SendBatch: %v", err)
	}
	if len(ids) != 1 || ids[0] != "mid-1" {
		t.Fatalf("unexpected ids: %v", ids)
	}

	fake.mu.Lock()
	assignedPart := fake.msgs[0].Attributes["_eh_part"]
	actorAttr := fake.msgs[0].Attributes[core.AttrCEActorSubject]
	siteAttr := fake.msgs[0].Attributes["site"]
	_, hasLegacyProp := fake.msgs[0].Attributes["_eh_prop_site"]
	ceIDAttr := fake.msgs[0].Attributes["ce-id"]
	reasonsCopy := append([]string(nil), fake.reasons...)
	fake.mu.Unlock()

	if siteAttr != "aus" || hasLegacyProp || ceIDAttr != "m-1" {
		t.Fatalf("unexpected bilingual attributes: site=%q hasLegacy=%v ce-id=%q", siteAttr, hasLegacyProp, ceIDAttr)
	}
	if actorAttr != "eh-go@corp.com" {
		t.Fatalf("expected actor attribute eh-go@corp.com, got %q", actorAttr)
	}
	if len(reasonsCopy) == 0 || !strings.Contains(reasonsCopy[0], "eh-go@corp.com") {
		t.Fatalf("expected x-goog-request-reason containing eh-go@corp.com, got %v", reasonsCopy)
	}

	events, err := scoped.ReceiveFromPartition(ctx, "telemetry", DefaultConsumerGroup, assignedPart, 10, EarliestEventPosition())
	if err != nil {
		t.Fatalf("ReceiveFromPartition: %v", err)
	}
	if len(events) != 1 || string(events[0].Body) != `{"temp":73.2}` || events[0].Properties["site"] != "aus" || events[0].MessageID != "m-1" || events[0].CorrelationID != "c-1" || events[0].ContentType != "application/json" {
		t.Fatalf("unexpected received events: %+v", events)
	}

	// Verify server-side Seek for SequenceNumber and Offset: ((seq >> 19) + ehEpochMs) - 1
	futureMs := time.Now().UTC().UnixMilli() + 60_000
	testSeq := ((futureMs - ehEpochMs) << 19) | 7
	expectedSeekMs := ((testSeq >> 19) + ehEpochMs) - 1
	if _, err := scoped.ReceiveFromPartition(ctx, "telemetry", DefaultConsumerGroup, assignedPart, 10, FromSequenceNumber(testSeq, false)); err != nil {
		t.Fatalf("ReceiveFromPartition seq seek: %v", err)
	}
	if _, err := scoped.ReceiveFromPartition(ctx, "telemetry", DefaultConsumerGroup, assignedPart, 10, FromOffset(fmt.Sprintf("%d", testSeq), false)); err != nil {
		t.Fatalf("ReceiveFromPartition offset seek: %v", err)
	}

	// Verify legacy _eh_prop_ / _eh_mid / _eh_seq decode parity
	fake.mu.Lock()
	if len(fake.seeks) != 3 {
		fake.mu.Unlock()
		t.Fatalf("expected 3 seeks, got %d", len(fake.seeks))
	}
	for _, si := range []int{1, 2} {
		if gotMs := fake.seeks[si].GetTime().AsTime().UnixMilli(); gotMs != expectedSeekMs {
			fake.mu.Unlock()
			t.Fatalf("seek[%d] gotMs=%d want=%d", si, gotMs, expectedSeekMs)
		}
	}
	fake.msgs = append(fake.msgs, &pubsubpb.PubsubMessage{
		MessageId:   "mid-legacy",
		Data:        []byte("legacy"),
		PublishTime: timestamppb.New(time.Now().UTC()),
		Attributes: map[string]string{
			"_eh_part":        assignedPart,
			"_eh_seq":         fmt.Sprintf("%d", testSeq+10),
			"_eh_mid":         "legacy-mid",
			"_eh_prop_region": "us-central",
		},
	})
	fake.mu.Unlock()

	legacyEvents, err := scoped.ReceiveFromPartition(ctx, "telemetry", DefaultConsumerGroup, assignedPart, 10, FromSequenceNumber(testSeq, false))
	if err != nil || len(legacyEvents) != 1 || legacyEvents[0].MessageID != "legacy-mid" || legacyEvents[0].Properties["region"] != "us-central" || legacyEvents[0].SequenceNumber != testSeq+10 {
		t.Fatalf("unexpected legacy decode events: %+v err=%v", legacyEvents, err)
	}

	if err := scoped.UpdateCheckpoint(ctx, events[0]); err != nil {
		t.Fatalf("UpdateCheckpoint: %v", err)
	}

	// Verify DeadlineExceeded mapping
	mapped := MapPubSubError(status.Error(codes.DeadlineExceeded, "deadline"))
	var be *BridgeError
	if !errors.As(mapped, &be) || be.StatusCode != 503 || !errors.Is(mapped, ErrServiceBusy) {
		t.Fatalf("expected 503 ErrServiceBusy for DeadlineExceeded, got %v", mapped)
	}
}

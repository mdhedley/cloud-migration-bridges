package awskinesis

import (
	"context"
	"errors"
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
)

type fakePubSubServer struct {
	pubsubpb.UnimplementedPublisherServer
	pubsubpb.UnimplementedSubscriberServer

	mu          sync.Mutex
	pubs        []*pubsubpb.PublishRequest
	reasons     []string
	acked       []string
	nextErr     error
	nextPullErr error
}

func (f *fakePubSubServer) Publish(ctx context.Context, req *pubsubpb.PublishRequest) (*pubsubpb.PublishResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.nextErr != nil {
		err := f.nextErr
		f.nextErr = nil
		return nil, err
	}
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if vals := md.Get(core.MetadataRequestReason); len(vals) > 0 {
			f.reasons = append(f.reasons, vals[0])
		}
	}
	f.pubs = append(f.pubs, req)
	return &pubsubpb.PublishResponse{MessageIds: []string{"go-kin-1"}}, nil
}

func (f *fakePubSubServer) Pull(_ context.Context, req *pubsubpb.PullRequest) (*pubsubpb.PullResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.nextPullErr != nil {
		err := f.nextPullErr
		f.nextPullErr = nil
		return nil, err
	}
	var out []*pubsubpb.ReceivedMessage
	idx := 0
	for _, p := range f.pubs {
		for _, m := range p.Messages {
			idx++
			if len(out) >= int(req.MaxMessages) {
				break
			}
			out = append(out, &pubsubpb.ReceivedMessage{
				AckId:   "ack-go-" + string(rune('0'+idx)),
				Message: m,
			})
		}
	}
	return &pubsubpb.PullResponse{ReceivedMessages: out}, nil
}

func (f *fakePubSubServer) Acknowledge(_ context.Context, req *pubsubpb.AcknowledgeRequest) (*emptypb.Empty, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.acked = append(f.acked, req.AckIds...)
	return &emptypb.Empty{}, nil
}

func (f *fakePubSubServer) ModifyAckDeadline(_ context.Context, _ *pubsubpb.ModifyAckDeadlineRequest) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, nil
}

func (f *fakePubSubServer) Seek(_ context.Context, _ *pubsubpb.SeekRequest) (*pubsubpb.SeekResponse, error) {
	return &pubsubpb.SeekResponse{}, nil
}

func TestGoKinesisUnaryPublishMetadataKPLAndClose(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	srv := grpc.NewServer()
	fake := &fakePubSubServer{}
	pubsubpb.RegisterPublisherServer(srv, fake)
	pubsubpb.RegisterSubscriberServer(srv, fake)
	go func() { _ = srv.Serve(ln) }()
	defer srv.Stop()

	ctx := context.Background()
	psClient, err := pubsub.NewClient(
		ctx,
		"proj-go",
		option.WithoutAuthentication(),
		option.WithEndpoint(ln.Addr().String()),
		option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
	)
	if err != nil {
		t.Fatalf("pubsub.NewClient: %v", err)
	}

	client, err := NewClient(ctx, Config{
		ProjectID:    "proj-go",
		PubSubClient: psClient,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	// Caller supplied PubSubClient -> ownsClient=false, close is safe no-op; verify separate offline client double Close() too.
	offline, err := NewClient(ctx, Config{ProjectID: "offline-proj"})
	if err != nil {
		t.Fatalf("offline NewClient: %v", err)
	}
	if offline.Native() == nil {
		t.Fatal("expected non-nil Native() *pubsub.Client")
	}
	if err := offline.Close(); err != nil {
		t.Fatalf("offline Close 1: %v", err)
	}
	if err := offline.Close(); err != nil {
		t.Fatalf("offline Close 2: %v", err)
	}

	scoped := client.ForAuditActor(core.AuditActor{
		Actor:    "alice@corp.com",
		AuthMode: core.AuthModeFederatedPrincipal,
	})
	if err := scoped.Close(); err != nil {
		t.Fatalf("clone Close: %v", err)
	}

	kpl := EncodeKPLAggregated([]KPLInnerRecord{
		{PartitionKey: "pk-go", Data: []byte("one")},
		{PartitionKey: "pk-go", Data: []byte("two")},
	})
	putOut, err := scoped.PutRecord(ctx, PutRecordInput{
		StreamName:   "e2e-stream",
		PartitionKey: "pk-go",
		Data:         kpl,
	})
	if err != nil {
		t.Fatalf("PutRecord: %v", err)
	}
	if !strings.HasPrefix(putOut.ShardID, "shardId-") || len(putOut.SequenceNumber) != 56 {
		t.Fatalf("unexpected PutRecordOutput: %+v", putOut)
	}

	fake.mu.Lock()
	pubCount := len(fake.pubs)
	reasons := append([]string(nil), fake.reasons...)
	actorAttr := ""
	if pubCount > 0 {
		actorAttr = fake.pubs[0].Messages[0].Attributes[core.AttrCEActorSubject]
	}
	fake.mu.Unlock()
	if pubCount != 2 {
		t.Fatalf("expected 2 de-aggregated publishes, got %d", pubCount)
	}
	if len(reasons) == 0 || !strings.Contains(reasons[0], "alice@corp.com") {
		t.Fatalf("expected x-goog-request-reason with alice@corp.com, got %v", reasons)
	}
	if actorAttr != "alice@corp.com" {
		t.Fatalf("expected ce-actorsubject=alice@corp.com, got %q", actorAttr)
	}

	it, err := scoped.GetShardIterator(ctx, GetShardIteratorInput{
		StreamName:             "e2e-stream",
		ShardID:                putOut.ShardID,
		ShardIteratorType:      "AT_SEQUENCE_NUMBER",
		StartingSequenceNumber: putOut.SequenceNumber,
	})
	if err != nil {
		t.Fatalf("GetShardIterator: %v", err)
	}
	gr1, err := scoped.GetRecords(ctx, GetRecordsInput{ShardIterator: it, Limit: 10})
	if err != nil || len(gr1.Records) != 2 {
		t.Fatalf("GetRecords #1 err=%v len=%d", err, len(gr1.Records))
	}
	if _, err := scoped.GetRecords(ctx, GetRecordsInput{ShardIterator: gr1.NextShardIterator, Limit: 10}); err != nil {
		t.Fatalf("GetRecords #2: %v", err)
	}
	fake.mu.Lock()
	ackedCount := len(fake.acked)
	fake.mu.Unlock()
	if ackedCount != 2 {
		t.Fatalf("expected 2 acked records on advance, got %d", ackedCount)
	}

	// DeadlineExceeded -> 503 ServiceUnavailable
	if !errors.Is(MapPubSubError(context.DeadlineExceeded), ErrTransientService) {
		t.Fatalf("expected context.DeadlineExceeded to map to ErrTransientService (503)")
	}
	if !errors.Is(MapPubSubError(status.Error(codes.DeadlineExceeded, "slow")), ErrTransientService) {
		t.Fatalf("expected gRPC DeadlineExceeded to map to ErrTransientService (503)")
	}

	_ = psClient.Close()
}

func TestGoKinesisEmulatorHostEnvRouting(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	srv := grpc.NewServer()
	fake := &fakePubSubServer{}
	pubsubpb.RegisterPublisherServer(srv, fake)
	pubsubpb.RegisterSubscriberServer(srv, fake)
	go func() { _ = srv.Serve(ln) }()
	defer srv.Stop()

	t.Setenv("PUBSUB_EMULATOR_HOST", ln.Addr().String())
	ctx := context.Background()
	client, err := NewClient(ctx, Config{ProjectID: "proj-emu"})
	if err != nil {
		t.Fatalf("NewClient with PUBSUB_EMULATOR_HOST: %v", err)
	}
	defer func() { _ = client.Close() }()

	out, err := client.PutRecord(ctx, PutRecordInput{
		StreamName:   "e2e-stream",
		PartitionKey: "pk-emu",
		Data:         []byte("emu-payload"),
	})
	if err != nil {
		t.Fatalf("PutRecord over PUBSUB_EMULATOR_HOST: %v", err)
	}
	if !strings.HasPrefix(out.ShardID, "shardId-") {
		t.Fatalf("unexpected ShardID %q", out.ShardID)
	}
	fake.mu.Lock()
	pubCount := len(fake.pubs)
	fake.mu.Unlock()
	if pubCount != 1 {
		t.Fatalf("expected 1 publish routed to emulator server, got %d", pubCount)
	}
}

type deadlinePullTransport struct {
	err error
}

func (d deadlinePullTransport) Publish(context.Context, string, []byte, map[string]string, string) (string, error) {
	return "", d.err
}
func (d deadlinePullTransport) Pull(context.Context, string, int32) ([]*pubsubpb.ReceivedMessage, error) {
	return nil, d.err
}
func (d deadlinePullTransport) Acknowledge(context.Context, string, []string) error { return nil }
func (d deadlinePullTransport) ModifyAckDeadline(context.Context, string, []string, int32) error {
	return nil
}
func (d deadlinePullTransport) Seek(context.Context, string, time.Time) error { return nil }

func TestGoKinesisGetRecordsDeadlineExceededEmpty(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	srv := grpc.NewServer()
	fake := &fakePubSubServer{}
	pubsubpb.RegisterPublisherServer(srv, fake)
	pubsubpb.RegisterSubscriberServer(srv, fake)
	go func() { _ = srv.Serve(ln) }()
	defer srv.Stop()

	ctx := context.Background()
	psClient, err := pubsub.NewClient(
		ctx,
		"proj-dl",
		option.WithoutAuthentication(),
		option.WithEndpoint(ln.Addr().String()),
		option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
	)
	if err != nil {
		t.Fatalf("pubsub.NewClient: %v", err)
	}
	defer func() { _ = psClient.Close() }()

	client, err := NewClient(ctx, Config{ProjectID: "proj-dl", PubSubClient: psClient})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	it, err := client.GetShardIterator(ctx, GetShardIteratorInput{
		StreamName:        "e2e-stream",
		ShardID:           "shardId-000000000000",
		ShardIteratorType: "TRIM_HORIZON",
	})
	if err != nil {
		t.Fatalf("GetShardIterator: %v", err)
	}

	// 1. gRPC codes.DeadlineExceeded on Pull -> empty Records, nil err
	fake.mu.Lock()
	fake.nextPullErr = status.Error(codes.DeadlineExceeded, "empty pull deadline")
	fake.mu.Unlock()
	gr, err := client.GetRecords(ctx, GetRecordsInput{ShardIterator: it, Limit: 10})
	if err != nil {
		t.Fatalf("GetRecords gRPC DeadlineExceeded should not fail, got: %v", err)
	}
	if len(gr.Records) != 0 {
		t.Fatalf("expected 0 records on DeadlineExceeded, got %d", len(gr.Records))
	}

	// 2. context.DeadlineExceeded on Pull -> empty Records, nil err
	clientCtxErr, err := NewClient(ctx, Config{
		ProjectID:    "proj-dl",
		PubSubClient: psClient,
		Transport:    deadlinePullTransport{err: context.DeadlineExceeded},
	})
	if err != nil {
		t.Fatalf("NewClient(deadlinePullTransport): %v", err)
	}
	gr2, err := clientCtxErr.GetRecords(ctx, GetRecordsInput{ShardIterator: it, Limit: 10})
	if err != nil || len(gr2.Records) != 0 {
		t.Fatalf("GetRecords context.DeadlineExceeded err=%v len=%d", err, len(gr2.Records))
	}

	// 3. Publish DeadlineExceeded still returns ErrTransientService (503)
	pubClient, err := NewClient(ctx, Config{
		ProjectID:    "proj-dl",
		PubSubClient: psClient,
		Transport:    deadlinePullTransport{err: status.Error(codes.DeadlineExceeded, "publish timeout")},
	})
	if err != nil {
		t.Fatalf("NewClient(publish deadline): %v", err)
	}
	_, putErr := pubClient.PutRecord(ctx, PutRecordInput{
		StreamName:   "e2e-stream",
		PartitionKey: "pk-dl",
		Data:         []byte("x"),
	})
	if !errors.Is(putErr, ErrTransientService) {
		t.Fatalf("PutRecord DeadlineExceeded got %v, want ErrTransientService (503)", putErr)
	}
}

func TestGoKinesisSubscribeToShard(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	srv := grpc.NewServer()
	fake := &fakePubSubServer{}
	pubsubpb.RegisterPublisherServer(srv, fake)
	pubsubpb.RegisterSubscriberServer(srv, fake)
	go func() { _ = srv.Serve(ln) }()
	defer srv.Stop()

	ctx := context.Background()
	psClient, err := pubsub.NewClient(
		ctx,
		"proj-efo",
		option.WithoutAuthentication(),
		option.WithEndpoint(ln.Addr().String()),
		option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
	)
	if err != nil {
		t.Fatalf("pubsub.NewClient: %v", err)
	}
	defer func() { _ = psClient.Close() }()

	client, err := NewClient(ctx, Config{ProjectID: "proj-efo", PubSubClient: psClient})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	putOut, err := client.PutRecord(ctx, PutRecordInput{
		StreamName:   "e2e-stream",
		PartitionKey: "pk-efo",
		Data:         []byte("efo-go-1"),
	})
	if err != nil {
		t.Fatalf("PutRecord: %v", err)
	}

	events, err := client.SubscribeToShard(ctx, SubscribeToShardInput{
		ConsumerARN:       "arn:aws:kinesis:us-east-1:000000000000:stream/e2e-stream/consumer/default-efo:1",
		ShardID:           putOut.ShardID,
		ShardIteratorType: "TRIM_HORIZON",
		MaxBatches:        1,
	})
	if err != nil {
		t.Fatalf("SubscribeToShard: %v", err)
	}
	if len(events) != 1 || len(events[0].Records) != 1 || string(events[0].Records[0].Data) != "efo-go-1" {
		t.Fatalf("unexpected SubscribeToShard events: %+v", events)
	}
	if events[0].ContinuationSequenceNumber != putOut.SequenceNumber {
		t.Fatalf("ContinuationSequenceNumber = %q, want %q", events[0].ContinuationSequenceNumber, putOut.SequenceNumber)
	}
}

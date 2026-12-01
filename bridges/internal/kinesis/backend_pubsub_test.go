package kinesis

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type mockPubSubGRPCServer struct {
	pubsubpb.UnimplementedPublisherServer
	pubsubpb.UnimplementedSubscriberServer

	mu                 sync.Mutex
	topics             map[string]*pubsubpb.Topic
	subs               map[string]*pubsubpb.Subscription
	subMsgs            map[string][]*pubsubpb.ReceivedMessage
	acked              map[string][]string
	pullCalls          map[string]int
	emptyFirstPullFor  map[string]int // subPath -> number of empty pulls remaining before delivering
	failCreateTopicN   int
	sawReturnImmedTrue bool
	ackCounter         int
}

func newMockPubSubGRPCServer() *mockPubSubGRPCServer {
	return &mockPubSubGRPCServer{
		topics:            make(map[string]*pubsubpb.Topic),
		subs:              make(map[string]*pubsubpb.Subscription),
		subMsgs:           make(map[string][]*pubsubpb.ReceivedMessage),
		acked:             make(map[string][]string),
		pullCalls:         make(map[string]int),
		emptyFirstPullFor: make(map[string]int),
	}
}

func (s *mockPubSubGRPCServer) CreateTopic(_ context.Context, req *pubsubpb.Topic) (*pubsubpb.Topic, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failCreateTopicN > 0 {
		s.failCreateTopicN--
		return nil, status.Error(codes.Unavailable, "transient startup error")
	}
	if _, exists := s.topics[req.GetName()]; exists {
		return nil, status.Error(codes.AlreadyExists, "topic exists")
	}
	s.topics[req.GetName()] = req
	return req, nil
}

func (s *mockPubSubGRPCServer) GetTopic(_ context.Context, req *pubsubpb.GetTopicRequest) (*pubsubpb.Topic, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.topics[req.GetTopic()]
	if !ok {
		return nil, status.Error(codes.NotFound, "topic not found")
	}
	return t, nil
}

func (s *mockPubSubGRPCServer) DeleteTopic(_ context.Context, req *pubsubpb.DeleteTopicRequest) (*emptypb.Empty, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.topics, req.GetTopic())
	return &emptypb.Empty{}, nil
}

func (s *mockPubSubGRPCServer) Publish(_ context.Context, req *pubsubpb.PublishRequest) (*pubsubpb.PublishResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.topics[req.GetTopic()]; !ok {
		return nil, status.Error(codes.NotFound, "topic not found")
	}
	var ids []string
	now := timestamppb.Now()
	for i, m := range req.GetMessages() {
		id := fmt.Sprintf("msg-%d-%d", time.Now().UnixNano(), i)
		ids = append(ids, id)
		shard := m.GetAttributes()["_kin_shard"]
		wantFilter := fmt.Sprintf(`attributes._kin_shard = %q`, shard)
		for subName, sub := range s.subs {
			if sub.GetTopic() != req.GetTopic() {
				continue
			}
			if sub.GetFilter() != "" && sub.GetFilter() != wantFilter {
				continue
			}
			s.ackCounter++
			ackID := fmt.Sprintf("ack-%d", s.ackCounter)
			s.subMsgs[subName] = append(s.subMsgs[subName], &pubsubpb.ReceivedMessage{
				AckId: ackID,
				Message: &pubsubpb.PubsubMessage{
					MessageId:   id,
					Data:        append([]byte(nil), m.GetData()...),
					OrderingKey: m.GetOrderingKey(),
					Attributes:  m.GetAttributes(),
					PublishTime: now,
				},
			})
		}
	}
	return &pubsubpb.PublishResponse{MessageIds: ids}, nil
}

func (s *mockPubSubGRPCServer) CreateSubscription(_ context.Context, req *pubsubpb.Subscription) (*pubsubpb.Subscription, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.topics[req.GetTopic()]; !ok {
		return nil, status.Error(codes.NotFound, "topic not found")
	}
	if _, exists := s.subs[req.GetName()]; exists {
		return nil, status.Error(codes.AlreadyExists, "sub exists")
	}
	s.subs[req.GetName()] = req
	return req, nil
}

func (s *mockPubSubGRPCServer) Seek(_ context.Context, req *pubsubpb.SeekRequest) (*pubsubpb.SeekResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.subs[req.GetSubscription()]; !ok {
		return nil, status.Error(codes.NotFound, "sub not found")
	}
	return &pubsubpb.SeekResponse{}, nil
}

func (s *mockPubSubGRPCServer) Pull(_ context.Context, req *pubsubpb.PullRequest) (*pubsubpb.PullResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if req.GetReturnImmediately() {
		s.sawReturnImmedTrue = true
	}
	subName := req.GetSubscription()
	if _, ok := s.subs[subName]; !ok {
		return nil, status.Error(codes.NotFound, "sub not found")
	}
	s.pullCalls[subName]++
	if rem := s.emptyFirstPullFor[subName]; rem > 0 {
		s.emptyFirstPullFor[subName] = rem - 1
		return &pubsubpb.PullResponse{}, nil
	}
	msgs := s.subMsgs[subName]
	maxN := int(req.GetMaxMessages())
	if maxN <= 0 || maxN > len(msgs) {
		maxN = len(msgs)
	}
	delivered := append([]*pubsubpb.ReceivedMessage(nil), msgs[:maxN]...)
	return &pubsubpb.PullResponse{ReceivedMessages: delivered}, nil
}

func (s *mockPubSubGRPCServer) ModifyAckDeadline(_ context.Context, _ *pubsubpb.ModifyAckDeadlineRequest) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, nil
}

func (s *mockPubSubGRPCServer) Acknowledge(_ context.Context, req *pubsubpb.AcknowledgeRequest) (*emptypb.Empty, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	subName := req.GetSubscription()
	s.acked[subName] = append(s.acked[subName], req.GetAckIds()...)
	ackSet := make(map[string]bool, len(req.GetAckIds()))
	for _, id := range req.GetAckIds() {
		ackSet[id] = true
	}
	var kept []*pubsubpb.ReceivedMessage
	for _, rm := range s.subMsgs[subName] {
		if !ackSet[rm.AckId] {
			kept = append(kept, rm)
		}
	}
	s.subMsgs[subName] = kept
	return &emptypb.Empty{}, nil
}

func startMockPubSubGRPC(t *testing.T, srv *mockPubSubGRPCServer) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	gs := grpc.NewServer()
	pubsubpb.RegisterPublisherServer(gs, srv)
	pubsubpb.RegisterSubscriberServer(gs, srv)
	go func() { _ = gs.Serve(ln) }()
	t.Cleanup(func() {
		gs.GracefulStop()
		_ = ln.Close()
	})
	return ln.Addr().String()
}

func TestPubSubBackendPutGetRecordsMockGRPC(t *testing.T) {
	srv := newMockPubSubGRPCServer()
	addr := startMockPubSubGRPC(t, srv)

	cfg := Config{
		GCPProjectID:       "test-proj",
		PubSubEmulatorHost: addr,
		VirtualShardCount:  4,
		MaxRecordBytes:     DefaultMaxRecordBytes,
		IteratorHMACKey:    []byte("0123456789abcdef0123456789abcdef"),
		SeedStreams:        DefaultE2ESeedTopology(4),
	}
	ctx := context.Background()
	b, err := NewPubSubBackend(ctx, cfg, nil)
	if err != nil {
		t.Fatalf("NewPubSubBackend: %v", err)
	}
	defer func() { _ = b.Close() }()

	// 1. Immediate Pull delivery path (with ReturnImmediately: true).
	put1, err := b.PutRecord(ctx, PutRecordRequest{
		StreamName:   DefaultE2EStreamName,
		PartitionKey: "kcl-immediate",
		Data:         []byte("payload-immediate"),
	})
	if err != nil {
		t.Fatalf("PutRecord immediate: %v", err)
	}
	it1, err := b.GetShardIterator(ctx, GetShardIteratorRequest{
		StreamName:             DefaultE2EStreamName,
		ShardId:                put1.ShardId,
		ShardIteratorType:      IteratorAtSequenceNumber,
		StartingSequenceNumber: put1.SequenceNumber,
	})
	if err != nil {
		t.Fatalf("GetShardIterator immediate: %v", err)
	}
	gr1, err := b.GetRecords(ctx, GetRecordsRequest{ShardIterator: it1.ShardIterator, Limit: 10})
	if err != nil {
		t.Fatalf("GetRecords immediate: %v", err)
	}
	if len(gr1.Records) != 1 || string(gr1.Records[0].Data) != "payload-immediate" {
		t.Fatalf("immediate GetRecords = %+v, want [payload-immediate]", gr1.Records)
	}
	srv.mu.Lock()
	sawRetImmed := srv.sawReturnImmedTrue
	srv.mu.Unlock()
	if !sawRetImmed {
		t.Fatal("expected GetRecords Pull to set ReturnImmediately: true")
	}

	// Advancing via NextShardIterator acks the delivered Pub/Sub message and returns empty.
	gr1Next, err := b.GetRecords(ctx, GetRecordsRequest{ShardIterator: gr1.NextShardIterator, Limit: 10})
	if err != nil || len(gr1Next.Records) != 0 {
		t.Fatalf("advance GetRecords = (%d recs, %v), want 0 recs", len(gr1Next.Records), err)
	}
	shIdx, ok := ParseShardIndex(put1.ShardId)
	if !ok {
		t.Fatalf("ParseShardIndex(%q) failed", put1.ShardId)
	}
	subPath1 := b.fullSub(DefaultE2EStreamName, "default", shIdx)
	srv.mu.Lock()
	ackedCount := len(srv.acked[subPath1])
	srv.mu.Unlock()
	if ackedCount != 1 {
		t.Fatalf("expected 1 acked message on %s after NextShardIterator advance, got %d", subPath1, ackedCount)
	}

	// 2. Initially-empty Pull falls back to b.mem immediately, and NextShardIterator skips duplicate replay.
	put2, err := b.PutRecord(ctx, PutRecordRequest{
		StreamName:   DefaultE2EStreamName,
		PartitionKey: "kcl-empty-pull-mem-fallback",
		Data:         []byte("payload-mem-fallback"),
	})
	if err != nil {
		t.Fatalf("PutRecord mem fallback: %v", err)
	}
	shIdx2, _ := ParseShardIndex(put2.ShardId)
	subPath2 := b.fullSub(DefaultE2EStreamName, "default", shIdx2)
	srv.mu.Lock()
	srv.emptyFirstPullFor[subPath2] = 1
	srv.mu.Unlock()

	it2, err := b.GetShardIterator(ctx, GetShardIteratorRequest{
		StreamName:             DefaultE2EStreamName,
		ShardId:                put2.ShardId,
		ShardIteratorType:      IteratorAtSequenceNumber,
		StartingSequenceNumber: put2.SequenceNumber,
	})
	if err != nil {
		t.Fatalf("GetShardIterator mem fallback: %v", err)
	}
	gr2, err := b.GetRecords(ctx, GetRecordsRequest{ShardIterator: it2.ShardIterator, Limit: 10})
	if err != nil {
		t.Fatalf("GetRecords mem fallback: %v", err)
	}
	if len(gr2.Records) != 1 || string(gr2.Records[0].Data) != "payload-mem-fallback" {
		t.Fatalf("mem fallback GetRecords = %+v, want [payload-mem-fallback]", gr2.Records)
	}
	// NextShardIterator advances past put2 even when delayed Pub/Sub Pull now delivers put2 (must dropAcks, no duplicate).
	gr2Next, err := b.GetRecords(ctx, GetRecordsRequest{ShardIterator: gr2.NextShardIterator, Limit: 10})
	if err != nil || len(gr2Next.Records) != 0 {
		t.Fatalf("NextShardIterator after mem fallback = (%+v, %v), want empty (no duplicate)", gr2Next.Records, err)
	}

	// 3. Multi-instance NextShardIterator replay: second PubSubBackend (no b.mem entry) polls empty Pull then catches up.
	bReader, err := NewPubSubBackend(ctx, cfg, nil)
	if err != nil {
		t.Fatalf("NewPubSubBackend reader: %v", err)
	}
	defer func() { _ = bReader.Close() }()

	// Writer publishes put3 directly to Pub/Sub (via b), reader polls with its own shard iterator.
	itReader, err := bReader.GetShardIterator(ctx, GetShardIteratorRequest{
		StreamName:        DefaultE2EStreamName,
		ShardId:           put2.ShardId,
		ShardIteratorType: IteratorLatest,
	})
	if err != nil {
		t.Fatalf("reader GetShardIterator: %v", err)
	}
	put3, err := b.PutRecord(ctx, PutRecordRequest{
		StreamName:      DefaultE2EStreamName,
		PartitionKey:    "kcl-replay",
		ExplicitHashKey: fmt.Sprintf("%d", shIdx2), // route deterministically to same shard if possible; verify with shardIdx below
		Data:            []byte("payload-next-iter-replay"),
	})
	if err != nil {
		t.Fatalf("PutRecord replay: %v", err)
	}
	// Get iterator specifically for put3's shard on bReader (where bReader.mem does NOT have put3).
	itReaderForPut3, err := bReader.GetShardIterator(ctx, GetShardIteratorRequest{
		StreamName:             DefaultE2EStreamName,
		ShardId:                put3.ShardId,
		ShardIteratorType:      IteratorAtSequenceNumber,
		StartingSequenceNumber: put3.SequenceNumber,
	})
	if err != nil {
		t.Fatalf("reader GetShardIterator(put3): %v", err)
	}
	_ = itReader
	shIdx3, _ := ParseShardIndex(put3.ShardId)
	subPath3 := b.fullSub(DefaultE2EStreamName, "default", shIdx3)
	srv.mu.Lock()
	srv.emptyFirstPullFor[subPath3] = 1
	srv.mu.Unlock()

	poll1, err := bReader.GetRecords(ctx, GetRecordsRequest{ShardIterator: itReaderForPut3.ShardIterator, Limit: 10})
	if err != nil || len(poll1.Records) != 0 || poll1.NextShardIterator == "" {
		t.Fatalf("reader poll1 = (%d recs, iter=%q, err=%v), want 0 recs + non-empty NextShardIterator", len(poll1.Records), poll1.NextShardIterator, err)
	}
	poll2, err := bReader.GetRecords(ctx, GetRecordsRequest{ShardIterator: poll1.NextShardIterator, Limit: 10})
	if err != nil || len(poll2.Records) != 1 || string(poll2.Records[0].Data) != "payload-next-iter-replay" {
		t.Fatalf("reader poll2 via NextShardIterator = (%+v, %v), want [payload-next-iter-replay]", poll2.Records, err)
	}
}

func TestPubSubBackendStartupFailureLoggedAndLazyEnsured(t *testing.T) {
	srv := newMockPubSubGRPCServer()
	srv.failCreateTopicN = 1 // Fail initial startup CreateTopic; NewPubSubBackend must still succeed non-fatally.
	addr := startMockPubSubGRPC(t, srv)

	cfg := Config{
		GCPProjectID:       "test-proj",
		PubSubEmulatorHost: addr,
		VirtualShardCount:  4,
		MaxRecordBytes:     DefaultMaxRecordBytes,
		IteratorHMACKey:    []byte("0123456789abcdef0123456789abcdef"),
		SeedStreams:        DefaultE2ESeedTopology(4),
	}
	ctx := context.Background()
	b, err := NewPubSubBackend(ctx, cfg, nil)
	if err != nil {
		t.Fatalf("NewPubSubBackend must stay non-fatal when seed topology fails: %v", err)
	}
	defer func() { _ = b.Close() }()

	// Lazy-ensure on PutRecord recovers from failed startup CreateTopic.
	putResp, err := b.PutRecord(ctx, PutRecordRequest{
		StreamName:   DefaultE2EStreamName,
		PartitionKey: "lazy-pk",
		Data:         []byte("lazy-payload"),
	})
	if err != nil {
		t.Fatalf("PutRecord after failed startup seed: %v", err)
	}
	itResp, err := b.GetShardIterator(ctx, GetShardIteratorRequest{
		StreamName:             DefaultE2EStreamName,
		ShardId:                putResp.ShardId,
		ShardIteratorType:      IteratorAtSequenceNumber,
		StartingSequenceNumber: putResp.SequenceNumber,
	})
	if err != nil {
		t.Fatalf("GetShardIterator after lazy ensure: %v", err)
	}
	gr, err := b.GetRecords(ctx, GetRecordsRequest{ShardIterator: itResp.ShardIterator, Limit: 10})
	if err != nil || len(gr.Records) != 1 || string(gr.Records[0].Data) != "lazy-payload" {
		t.Fatalf("GetRecords after lazy ensure = (%+v, %v)", gr.Records, err)
	}
}

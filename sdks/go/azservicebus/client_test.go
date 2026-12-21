package azservicebus

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"

	pubsub "cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"github.com/google/uuid"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type fakePubSubTransport struct {
	mu        sync.Mutex
	published []map[string]string
	reasons   []string
	pullQueue []PulledMessage
	acked     []string
	deadlines []int32
	createErr error
	pubErr    error
	pullErr   error
	modAckErr error
	seq       int
}

func (f *fakePubSubTransport) CreateTopic(_ context.Context, _ string) error {
	return f.createErr
}

func (f *fakePubSubTransport) CreateSubscription(_ context.Context, _, _ string, _ bool) error {
	return status.Error(codes.AlreadyExists, "already exists")
}

func (f *fakePubSubTransport) Publish(ctx context.Context, _ string, _ []byte, attrs map[string]string, _ string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.pubErr != nil {
		return "", f.pubErr
	}
	if md, ok := metadata.FromOutgoingContext(ctx); ok {
		if vals := md.Get(core.MetadataRequestReason); len(vals) > 0 {
			f.reasons = append(f.reasons, vals[0])
		}
	}
	cp := make(map[string]string, len(attrs))
	for k, v := range attrs {
		cp[k] = v
	}
	f.published = append(f.published, cp)
	f.seq++
	return fmt.Sprintf("go-msg-%d", f.seq), nil
}

func (f *fakePubSubTransport) Pull(_ context.Context, _ string, maxMessages int32) ([]PulledMessage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.pullErr != nil {
		return nil, f.pullErr
	}
	n := int(maxMessages)
	if n > len(f.pullQueue) {
		n = len(f.pullQueue)
	}
	out := append([]PulledMessage(nil), f.pullQueue[:n]...)
	f.pullQueue = f.pullQueue[n:]
	return out, nil
}

func (f *fakePubSubTransport) Acknowledge(_ context.Context, _ string, ackIDs []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.acked = append(f.acked, ackIDs...)
	return nil
}

func (f *fakePubSubTransport) ModifyAckDeadline(_ context.Context, _ string, _ []string, seconds int32) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.modAckErr != nil {
		return f.modAckErr
	}
	f.deadlines = append(f.deadlines, seconds)
	return nil
}

func TestNativeEscapeHatchAndDotNetGuid(t *testing.T) {
	ctx := context.Background()
	c, err := NewClient(ctx, ClientOptions{
		ProjectID: "offline-proj",
		ClientOptions: []option.ClientOption{
			option.WithoutAuthentication(),
			option.WithEndpoint("127.0.0.1:1"),
			option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
		},
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer c.Close()
	if c.Native() == (*pubsub.Client)(nil) {
		t.Fatal("expected non-nil *pubsub.Client native escape hatch")
	}

	// Production constructor must require a ProjectID (no hidden test defaults).
	t.Setenv("GOOGLE_CLOUD_PROJECT", "")
	t.Setenv("GCP_PROJECT", "")
	if _, err := NewClient(ctx, ClientOptions{Transport: &fakePubSubTransport{}}); err == nil {
		t.Fatal("expected error when ProjectID and env vars are empty")
	}
	if _, err := NewQueueClient(ctx, ClientOptions{Transport: &fakePubSubTransport{}}); err == nil {
		t.Fatal("expected error when QueueClient ProjectID and env vars are empty")
	}

	u := uuid.MustParse("00112233-4455-6677-8899-aabbccddeeff")
	raw := UUIDToDotNetGuidBytes(u)
	if got := hex.EncodeToString(raw); got != "33221100554477668899aabbccddeeff" {
		t.Fatalf("mixed-endian mismatch: got %s", got)
	}
	decoded, err := DotNetGuidBytesToUUID(raw)
	if err != nil || decoded != u {
		t.Fatalf("DotNetGuidBytesToUUID(%v) = (%v, %v)", raw, decoded, err)
	}
}

func TestRoundTripClampingLockLossAndErrorPropagation(t *testing.T) {
	ctx := context.Background()
	tr := &fakePubSubTransport{}
	c, err := NewClient(ctx, ClientOptions{ProjectID: "proj-go", Transport: tr})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer c.Close()

	actor := core.AuditActor{
		Actor:     "alice@contoso.com",
		OIDCToken: "eyJhbGciOiJSUzI1NiJ9.go-secret",
		AuthMode:  core.AuthModeFederatedPrincipal,
	}
	if strings.Contains(fmt.Sprint(actor), "go-secret") {
		t.Fatal("AuditActor leaked OIDCToken")
	}

	scoped := c.ForAuditActor(actor)
	defer scoped.Close()

	if _, err := scoped.EnsureQueue(ctx, "orders", false); err != nil {
		t.Fatalf("EnsureQueue idempotent AlreadyExists failed: %v", err)
	}

	sender := scoped.NewSender("orders")
	ids, err := sender.SendMessages(core.WithAuditActor(ctx, actor), []Message{{Body: []byte("hello"), MessageID: "m-1"}})
	if err != nil || len(ids) != 1 {
		t.Fatalf("SendMessages = (%v, %v)", ids, err)
	}
	if tr.published[0]["ce-actorsubject"] != "alice@contoso.com" || len(tr.reasons) == 0 {
		t.Fatalf("expected audit stamping, got attrs=%v reasons=%v", tr.published[0], tr.reasons)
	}

	tr.pullQueue = append(tr.pullQueue, PulledMessage{
		AckID:           "ack-go-1",
		MessageID:       "m-1",
		Data:            []byte("hello"),
		Attributes:      map[string]string{"_sb_id": "m-1", "kind": "rush"},
		DeliveryAttempt: 2,
	})
	rec := scoped.NewReceiverForQueue("orders", 1800, "")
	msgs, err := rec.ReceiveMessages(ctx, 1)
	if err != nil || len(msgs) != 1 {
		t.Fatalf("ReceiveMessages = (%v, %v)", msgs, err)
	}
	if tr.deadlines[0] != 600 {
		t.Fatalf("expected ack deadline clamped to 600, got %d", tr.deadlines[0])
	}
	gotUUID, err := DotNetGuidBytesToUUID(msgs[0].DeliveryTag)
	if err != nil || gotUUID.String() != msgs[0].LockToken {
		t.Fatalf("deliveryTag/lockToken mismatch: %v %s", err, msgs[0].LockToken)
	}
	if err := rec.RenewMessageLock(ctx, msgs[0], 1200); err != nil {
		t.Fatalf("RenewMessageLock: %v", err)
	}
	if tr.deadlines[len(tr.deadlines)-1] != 600 {
		t.Fatalf("expected renew ack deadline clamped to 600, got %d", tr.deadlines[len(tr.deadlines)-1])
	}
	if err := rec.CompleteMessage(ctx, msgs[0]); err != nil {
		t.Fatalf("CompleteMessage: %v", err)
	}
	if err := rec.CompleteMessage(ctx, msgs[0]); !errors.Is(err, ErrMessageLockLost) {
		t.Fatalf("expected ErrMessageLockLost on double complete, got %v", err)
	}

	// Never swallow PermissionDenied, Unavailable, or DeadlineExceeded as ErrNotFound
	tr.createErr = status.Error(codes.PermissionDenied, "denied")
	_, err = scoped.EnsureQueue(ctx, "orders", false)
	if !errors.Is(err, ErrUnauthorizedAccess) || errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrUnauthorizedAccess (!ErrNotFound), got %v", err)
	}
	tr.createErr = nil

	tr.pubErr = status.Error(codes.Unavailable, "down")
	_, err = sender.SendMessages(ctx, []Message{{Body: []byte("hi")}})
	if !errors.Is(err, ErrServiceBusy) || errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrServiceBusy (!ErrNotFound), got %v", err)
	}
	tr.pubErr = nil

	tr.pullErr = status.Error(codes.DeadlineExceeded, "timeout")
	_, err = rec.ReceiveMessages(ctx, 1)
	if !errors.Is(err, ErrServiceTimeout) || errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrServiceTimeout (!ErrNotFound), got %v", err)
	}
	tr.pullErr = nil

	qc, err := NewQueueClient(ctx, ClientOptions{ProjectID: "proj-go", QueueName: "work", Transport: tr})
	if err != nil {
		t.Fatalf("NewQueueClient: %v", err)
	}
	defer qc.Close()
	if err := qc.Create(ctx); err != nil {
		t.Fatalf("QueueClient.Create: %v", err)
	}
	if _, err := qc.SendMessage(ctx, strings.Repeat("x", 65537)); !errors.Is(err, ErrMessageSizeExceeded) {
		t.Fatalf("expected ErrMessageSizeExceeded, got %v", err)
	}
	tr.pullQueue = append(tr.pullQueue, PulledMessage{AckID: "ack-q1", MessageID: "q-1", Data: []byte("job"), DeliveryAttempt: 1})
	qMsgs, err := qc.ReceiveMessages(ctx, 1, 900)
	if err != nil || len(qMsgs) != 1 {
		t.Fatalf("QueueClient.ReceiveMessages = (%v, %v)", qMsgs, err)
	}
	nextPop, err := qc.UpdateMessage(ctx, qMsgs[0].MessageID, qMsgs[0].PopReceipt, 1200)
	if err != nil {
		t.Fatalf("UpdateMessage: %v", err)
	}
	if err := qc.DeleteMessage(ctx, qMsgs[0].MessageID, qMsgs[0].PopReceipt); !errors.Is(err, ErrPopReceiptMismatch) {
		t.Fatalf("expected ErrPopReceiptMismatch, got %v", err)
	}
	if err := qc.DeleteMessage(ctx, qMsgs[0].MessageID, nextPop); err != nil {
		t.Fatalf("DeleteMessage: %v", err)
	}

	// Session-mismatch ModifyAckDeadline(..., 0) maps Pub/Sub errors cleanly instead of swallowing them.
	tr.pullQueue = append(tr.pullQueue, PulledMessage{
		AckID:      "ack-mismatch",
		MessageID:  "m-mismatch",
		Data:       []byte("other"),
		Attributes: map[string]string{"_sb_session_id": "sess-other"},
	})
	tr.modAckErr = status.Error(codes.Unavailable, "modack unavailable")
	sessRec := scoped.NewReceiverForQueue("orders", 60, "sess-wanted")
	_, err = sessRec.ReceiveMessages(ctx, 1)
	if !errors.Is(err, ErrServiceBusy) {
		t.Fatalf("expected ErrServiceBusy on session-mismatch ModifyAckDeadline error, got %v", err)
	}
	tr.modAckErr = nil

	// Write-side reserved ApplicationProperty guard rejects _sb_id and _bridge_envelope before publish.
	pubCountBefore := len(tr.published)
	for _, reservedKey := range []string{"_sb_id", "_bridge_envelope", "_bridge_meta", "ce-id"} {
		_, err := sender.SendMessages(ctx, []Message{{
			Body:                  []byte("payload"),
			ApplicationProperties: map[string]any{reservedKey: "spoof"},
		}})
		if !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("expected ErrInvalidArgument for reserved key %q, got %v", reservedKey, err)
		}
	}
	if len(tr.published) != pubCountBefore {
		t.Fatalf("expected zero publishes on reserved-key rejection, got %d new", len(tr.published)-pubCountBefore)
	}
}

type recordingPublisherServer struct {
	pubsubpb.UnimplementedPublisherServer
	mu       sync.Mutex
	requests []*pubsubpb.PublishRequest
}

func (s *recordingPublisherServer) Publish(_ context.Context, req *pubsubpb.PublishRequest) (*pubsubpb.PublishResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests = append(s.requests, req)
	ids := make([]string, len(req.Messages))
	for i := range req.Messages {
		ids[i] = fmt.Sprintf("rpc-msg-%d-%d", len(s.requests), i+1)
	}
	return &pubsubpb.PublishResponse{MessageIds: ids}, nil
}

func TestRealPubSubClientPublishWithSessionAndPartitionOrderingKey(t *testing.T) {
	ctx := context.Background()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	defer lis.Close()

	srv := grpc.NewServer()
	pubSrv := &recordingPublisherServer{}
	pubsubpb.RegisterPublisherServer(srv, pubSrv)
	go func() {
		_ = srv.Serve(lis)
	}()
	defer srv.Stop()

	ps, err := pubsub.NewClient(
		ctx,
		"proj-go",
		option.WithEndpoint(lis.Addr().String()),
		option.WithoutAuthentication(),
		option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
	)
	if err != nil {
		t.Fatalf("pubsub.NewClient: %v", err)
	}
	defer ps.Close()

	c, err := NewClient(ctx, ClientOptions{
		ProjectID:    "proj-go",
		PubSubClient: ps,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer c.Close()

	sender := c.NewSender("orders")
	ids1, err := sender.SendMessages(ctx, []Message{{
		Body:      []byte("hello"),
		SessionID: "sess-1",
	}})
	if err != nil {
		t.Fatalf("SendMessages with SessionID failed: %v", err)
	}
	if len(ids1) != 1 || ids1[0] == "" {
		t.Fatalf("unexpected message IDs for SessionID: %v", ids1)
	}

	ids2, err := sender.SendMessages(ctx, []Message{{
		Body:         []byte("world"),
		PartitionKey: "pk-1",
	}})
	if err != nil {
		t.Fatalf("SendMessages with PartitionKey failed: %v", err)
	}
	if len(ids2) != 1 || ids2[0] == "" {
		t.Fatalf("unexpected message IDs for PartitionKey: %v", ids2)
	}

	pubSrv.mu.Lock()
	defer pubSrv.mu.Unlock()
	if len(pubSrv.requests) != 2 {
		t.Fatalf("expected 2 Publish RPCs, got %d", len(pubSrv.requests))
	}
	if got := pubSrv.requests[0].Messages[0].OrderingKey; got != "sess-1" {
		t.Fatalf("expected first RPC OrderingKey=sess-1, got %q", got)
	}
	if got := pubSrv.requests[1].Messages[0].OrderingKey; got != "pk-1" {
		t.Fatalf("expected second RPC OrderingKey=pk-1, got %q", got)
	}
}

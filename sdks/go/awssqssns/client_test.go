package awssqssns

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	pubsub "cloud.google.com/go/pubsub/v2"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type fakePublishRecord struct {
	topic       string
	body        string
	attrs       map[string]string
	orderingKey string
	reason      string
}

type fakePubSubTransport struct {
	mu        sync.Mutex
	published []fakePublishRecord
	pullQueue []PulledMessage
	acked     []string
	nextErr   error
	seq       int
}

func (f *fakePubSubTransport) Publish(ctx context.Context, topicPath string, data []byte, attrs map[string]string, orderingKey string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.nextErr != nil {
		return "", f.nextErr
	}
	f.seq++
	var reason string
	if md, ok := metadata.FromOutgoingContext(ctx); ok {
		if vals := md.Get(core.MetadataRequestReason); len(vals) > 0 {
			reason = vals[0]
		}
	}
	cpAttrs := make(map[string]string, len(attrs))
	for k, v := range attrs {
		cpAttrs[k] = v
	}
	f.published = append(f.published, fakePublishRecord{
		topic:       topicPath,
		body:        string(data),
		attrs:       cpAttrs,
		orderingKey: orderingKey,
		reason:      reason,
	})
	return fmt.Sprintf("go-msg-%d", f.seq), nil
}

func (f *fakePubSubTransport) Pull(_ context.Context, _ string, maxMessages int32) ([]PulledMessage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.nextErr != nil {
		return nil, f.nextErr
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

func (f *fakePubSubTransport) ModifyAckDeadline(_ context.Context, _ string, _ []string, _ int32) error {
	return nil
}

func TestNativeEscapeHatchOffline(t *testing.T) {
	ctx := context.Background()
	testOpts := []option.ClientOption{
		option.WithoutAuthentication(),
		option.WithEndpoint("127.0.0.1:1"),
		option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
	}
	sqs, err := NewSQSClient(ctx, ClientOptions{ProjectID: "offline-proj", ClientOptions: testOpts})
	if err != nil {
		t.Fatalf("NewSQSClient: %v", err)
	}
	defer sqs.Close()

	sns, err := NewSNSClient(ctx, ClientOptions{ProjectID: "offline-proj", ClientOptions: testOpts})
	if err != nil {
		t.Fatalf("NewSNSClient: %v", err)
	}
	defer sns.Close()

	var psSQS *pubsub.Client = sqs.Native()
	var psSNS *pubsub.Client = sns.Native()
	if psSQS == nil || psSNS == nil {
		t.Fatal("expected non-nil *pubsub.Client native escape hatch")
	}

	// Production constructors must require ProjectID (no hidden test defaults).
	t.Setenv("GOOGLE_CLOUD_PROJECT", "")
	t.Setenv("GCP_PROJECT", "")
	if _, err := NewSQSClient(ctx, ClientOptions{Transport: &fakePubSubTransport{}}); err == nil {
		t.Fatal("expected error when SQS ProjectID and env vars are empty")
	}
	if _, err := NewSNSClient(ctx, ClientOptions{Transport: &fakePubSubTransport{}}); err == nil {
		t.Fatal("expected error when SNS ProjectID and env vars are empty")
	}
}

func TestActorPreservationAuditStampingAndRedaction(t *testing.T) {
	ctx := context.Background()
	tr := &fakePubSubTransport{}
	base, err := NewSQSClient(ctx, ClientOptions{ProjectID: "p1", Transport: tr})
	if err != nil {
		t.Fatalf("NewSQSClient: %v", err)
	}
	defer base.Close()

	snsBase, err := NewSNSClient(ctx, ClientOptions{ProjectID: "p1", Transport: tr})
	if err != nil {
		t.Fatalf("NewSNSClient: %v", err)
	}
	defer snsBase.Close()

	const secret = "go-oidc-secret-token"
	actor := core.AuditActor{
		Actor:     "arn:aws:sts::123456789012:assumed-role/app/s1",
		OIDCToken: secret,
		AuthMode:  core.AuthModeFederatedPrincipal,
		Reason:    "checkout",
	}
	if strings.Contains(fmt.Sprint(actor), secret) {
		t.Fatal("OIDCToken leaked in AuditActor string")
	}
	b, _ := json.Marshal(actor)
	if strings.Contains(string(b), secret) {
		t.Fatal("OIDCToken leaked in JSON serialization")
	}

	scoped := base.WithAuditActor(actor)
	if scoped == base {
		t.Fatal("expected distinct cloned *SQSClient")
	}

	res, err := scoped.SendMessage(ctx, SendMessageInput{
		QueueURL:    "http://localhost:8083/000000000000/orders",
		MessageBody: `{"id":"1"}`,
		MessageAttributes: map[string]MessageAttributeValue{
			"event_type": {DataType: "String", StringValue: "order.created"},
		},
	})
	if err != nil {
		t.Fatalf("SendMessage: %v", err)
	}
	if res.MD5OfMessageBody != MD5OfMessageBody(`{"id":"1"}`) || res.MD5OfMessageAttributes == "" {
		t.Fatalf("unexpected MD5 output: %+v", res)
	}
	last := tr.published[len(tr.published)-1]
	if last.attrs[core.AttrCEActorSubject] != actor.Actor {
		t.Fatalf("missing ce-actorsubject: %+v", last.attrs)
	}
	if !strings.Contains(last.reason, "src=sqs.SendMessage") || strings.Contains(last.reason, secret) {
		t.Fatalf("unexpected reason header: %q", last.reason)
	}

	snsScoped := snsBase.WithAuditActor(actor)
	if _, err := snsScoped.Publish(ctx, "arn:aws:sns:us-east-1:000000000000:order-events", "hi", "", nil, ""); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if tr.published[len(tr.published)-1].attrs[core.AttrCEActorSubject] != actor.Actor {
		t.Fatal("SNS publish missing ce-actorsubject")
	}
}

func TestMD5LimitsFIFOReceiptsPurgeAndTransientErrors(t *testing.T) {
	ctx := context.Background()
	for _, k := range []string{
		"_bridge_meta",
		"googclient_bridge_audit_actor",
		"x-bridge-audit-actor",
		"_t.k",
		"_sqs_delay",
		"_dedup_id",
		"_dlq_source_sub",
		"ce-actorsubject",
	} {
		if !IsInternalSQSAttribute(k) {
			t.Fatalf("expected internal attr: %s", k)
		}
	}
	if IsInternalSQSAttribute("event_type") {
		t.Fatal("event_type must not be internal")
	}
	if got := MD5OfMessageAttributes(map[string]MessageAttributeValue{
		"_bridge_x":       {DataType: "String", StringValue: "1"},
		"ce-actorsubject": {DataType: "String", StringValue: "alice"},
		"_dlq_source_sub": {DataType: "String", StringValue: "sub"},
	}); got != "" {
		t.Fatalf("expected empty attr MD5, got %q", got)
	}

	tr := &fakePubSubTransport{
		pullQueue: []PulledMessage{
			{
				AckID:           "ack-go-1",
				MessageID:       "pm-1",
				Data:            []byte("hello"),
				DeliveryAttempt: 1,
				Attributes: map[string]string{
					"ce-actorsubject":               "alice",
					"googclient_bridge_audit_actor": "alice",
					"_dlq_source_sub":               "sub-1",
				},
			},
		},
	}
	sqs, _ := NewSQSClient(ctx, ClientOptions{ProjectID: "p1", Transport: tr})
	sns, _ := NewSNSClient(ctx, ClientOptions{ProjectID: "p1", Transport: tr})

	msgs, err := sqs.ReceiveMessage(ctx, ReceiveMessageInput{
		QueueURL:       "orders",
		AttributeNames: []string{"All"},
	})
	if err != nil || len(msgs) != 1 {
		t.Fatalf("ReceiveMessage failed: %v, %+v", err, msgs)
	}
	if len(msgs[0].MessageAttributes) != 0 || msgs[0].MD5OfMessageAttributes != "" {
		t.Fatalf("expected empty user attrs & attr MD5: %+v", msgs[0])
	}
	if msgs[0].Attributes["AWSTraceHeader"] != "alice" {
		t.Fatalf("expected actor trace header: %+v", msgs[0].Attributes)
	}
	if err := sqs.DeleteMessage(ctx, "orders", msgs[0].ReceiptHandle); err != nil {
		t.Fatalf("DeleteMessage: %v", err)
	}

	if _, err := sqs.SendMessage(ctx, SendMessageInput{QueueURL: "orders", MessageBody: strings.Repeat("a", MaxMessageBytes)}); err != nil {
		t.Fatalf("exact 256KiB failed: %v", err)
	}
	if _, err := sqs.SendMessage(ctx, SendMessageInput{QueueURL: "orders", MessageBody: strings.Repeat("a", MaxMessageBytes+1)}); !errors.Is(err, ErrInvalidParameterValue) {
		t.Fatalf("expected InvalidParameterValue for >256KiB, got %v", err)
	}
	if _, err := sqs.SendMessage(ctx, SendMessageInput{QueueURL: "orders", MessageBody: "x", MessageGroupID: "g1"}); !errors.Is(err, ErrInvalidParameterValue) {
		t.Fatalf("expected non-fifo reject MessageGroupID, got %v", err)
	}
	if _, err := sqs.SendMessage(ctx, SendMessageInput{QueueURL: "orders.fifo", MessageBody: "x"}); !errors.Is(err, ErrInvalidParameterValue) {
		t.Fatalf("expected fifo require MessageGroupID, got %v", err)
	}
	if _, err := sqs.SendMessage(ctx, SendMessageInput{QueueURL: "orders.fifo", MessageBody: "x", MessageGroupID: "grp-1", MessageDeduplicationID: "d-1"}); err != nil {
		t.Fatalf("fifo send failed: %v", err)
	}
	if tr.published[len(tr.published)-1].orderingKey != "grp-1" {
		t.Fatal("expected orderingKey grp-1")
	}

	if _, err := sqs.SendMessageBatch(ctx, "orders", nil); !errors.Is(err, ErrEmptyBatchRequest) {
		t.Fatalf("expected EmptyBatchRequest, got %v", err)
	}
	var eleven []BatchEntry
	for i := 0; i < 11; i++ {
		eleven = append(eleven, BatchEntry{ID: fmt.Sprint(i), MessageBody: "x"})
	}
	if _, err := sqs.SendMessageBatch(ctx, "orders", eleven); !errors.Is(err, ErrTooManyEntriesInBatchRequest) {
		t.Fatalf("expected TooManyEntries, got %v", err)
	}
	if _, err := sqs.SendMessageBatch(ctx, "orders", []BatchEntry{{ID: "a", MessageBody: "1"}, {ID: "a", MessageBody: "2"}}); !errors.Is(err, ErrBatchEntryIdsNotDistinct) {
		t.Fatalf("expected BatchEntryIdsNotDistinct, got %v", err)
	}
	if _, err := sqs.SendMessageBatch(ctx, "orders", []BatchEntry{{ID: "1", MessageBody: strings.Repeat("a", 200000)}, {ID: "2", MessageBody: strings.Repeat("b", 70000)}}); !errors.Is(err, ErrBatchRequestTooLong) {
		t.Fatalf("expected BatchRequestTooLong, got %v", err)
	}

	if err := sqs.PurgeQueue("purge-test"); err != nil {
		t.Fatalf("PurgeQueue: %v", err)
	}
	if err := sqs.PurgeQueue("purge-test"); !errors.Is(err, ErrPurgeQueueInProgress) {
		t.Fatalf("expected PurgeQueueInProgress, got %v", err)
	}

	codec, _ := NewReceiptCodec([]byte("secret"))
	rh := codec.Encode(ReceiptPayload{SubShortID: "orders", LeaseUUID: "l1", ExpiresEpochMs: 1234, AckID: "ack-9"})
	if !strings.HasPrefix(rh, "AQEBv1.") {
		t.Fatalf("bad handle prefix: %s", rh)
	}
	if _, err := codec.Decode(rh, "other"); !errors.Is(err, ErrReceiptHandleIsInvalid) {
		t.Fatalf("expected ReceiptHandleIsInvalid for wrong queue, got %v", err)
	}

	// Transient gRPC error propagation
	tr.nextErr = status.Error(codes.Unavailable, "transient unavailable")
	if _, err := sqs.SendMessage(ctx, SendMessageInput{QueueURL: "orders", MessageBody: "hi"}); !errors.Is(err, ErrTransientService) {
		t.Fatalf("expected ErrTransientService, got %v", err)
	}
	if _, err := sns.Publish(ctx, "order-events", "hi", "", nil, ""); !errors.Is(err, ErrTransientService) {
		t.Fatalf("expected ErrTransientService, got %v", err)
	}
	tr.nextErr = status.Error(codes.NotFound, "missing")
	if _, err := sqs.SendMessage(ctx, SendMessageInput{QueueURL: "orders", MessageBody: "hi"}); !errors.Is(err, ErrQueueDoesNotExist) {
		t.Fatalf("expected ErrQueueDoesNotExist, got %v", err)
	}
	if _, err := sns.Publish(ctx, "order-events", "hi", "", nil, ""); !errors.Is(err, ErrTopicNotFound) {
		t.Fatalf("expected ErrTopicNotFound, got %v", err)
	}

	if got := CompilePubSubFilter(`{"event_type":["order.created","order.paid"]}`); got != `(attributes.event_type = "order.created" OR attributes.event_type = "order.paid" OR attributes."_t.event_type" = "String.Array")` {
		t.Fatalf("unexpected compiled filter: %q", got)
	}
	if !MatchesFilterPolicy(
		`{"event_type":[{"prefix":"order."}],"amount":[{"numeric":[">=",10,"<",100]}],"ip":[{"cidr":"10.0.0.0/8"}]}`,
		map[string]MessageAttributeValue{
			"event_type": {DataType: "String", StringValue: "order.created"},
			"amount":     {DataType: "Number", StringValue: "42"},
			"ip":         {DataType: "String", StringValue: "10.1.2.3"},
		},
		"",
		"MessageAttributes",
	) {
		t.Fatal("expected FilterPolicy match")
	}

	// Regression checks for null/array/malformed JSON and mismatched clause types (New Blocking C)
	if MatchesFilterPolicy("null", map[string]MessageAttributeValue{"a": {DataType: "String", StringValue: "1"}}, "", "MessageAttributes") {
		t.Fatal("expected false for null policy")
	}
	if MatchesFilterPolicy("[1]", map[string]MessageAttributeValue{"a": {DataType: "String", StringValue: "1"}}, "", "MessageAttributes") {
		t.Fatal("expected false for array policy")
	}
	if MatchesFilterPolicy(`{"a":["1"]}`, nil, "null", "MessageBody") {
		t.Fatal("expected false for null MessageBody")
	}
	if MatchesFilterPolicy(`{"a":[{"exists":false}]}`, nil, "null", "MessageBody") {
		t.Fatal("expected false for null MessageBody even with exists:false")
	}
	if !MatchesFilterPolicy(`{"a":[{"exists":false}]}`, nil, "{}", "MessageBody") {
		t.Fatal("expected true for empty object MessageBody with exists:false")
	}
	if MatchesFilterPolicy(`{"a":[{"exists":"yes"}]}`, map[string]MessageAttributeValue{}, "", "MessageAttributes") {
		t.Fatal("expected false for non-boolean exists clause")
	}
	if MatchesFilterPolicy(`{"a":[{"prefix":123}]}`, map[string]MessageAttributeValue{"a": {DataType: "String", StringValue: "123"}}, "", "MessageAttributes") {
		t.Fatal("expected false for non-string prefix clause")
	}
	if got := CompilePubSubFilter("null"); got != "" {
		t.Fatalf("expected empty compiled filter for null, got %q", got)
	}
	if got := CompilePubSubFilter("[1]"); got != "" {
		t.Fatalf("expected empty compiled filter for array, got %q", got)
	}
}

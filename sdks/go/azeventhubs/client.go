package azeventhubs

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"maps"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	DefaultPartitionCount = 4
	DefaultMaxBatchBytes  = 1_048_576
	DefaultConsumerGroup  = "$Default"
	ehEpochMs             = int64(1_577_836_800_000) // 2020-01-01T00:00:00Z
)

type PubSubTransport interface {
	CreateTopic(ctx context.Context, topicPath string) error
	CreateSubscription(ctx context.Context, subPath, topicPath, filter string) error
	PublishBatch(ctx context.Context, topicPath string, messages []*pubsubpb.PubsubMessage) ([]string, error)
	Seek(ctx context.Context, subPath string, at time.Time) error
	Pull(ctx context.Context, subPath string, maxMessages int32) ([]*pubsubpb.ReceivedMessage, error)
	Acknowledge(ctx context.Context, subPath string, ackIDs []string) error
}

type gcpPubSubTransport struct {
	client *pubsub.Client
}

func (t *gcpPubSubTransport) CreateTopic(ctx context.Context, topicPath string) error {
	_, err := t.client.TopicAdminClient.CreateTopic(ctx, &pubsubpb.Topic{Name: topicPath})
	return err
}

func (t *gcpPubSubTransport) CreateSubscription(ctx context.Context, subPath, topicPath, filter string) error {
	_, err := t.client.SubscriptionAdminClient.CreateSubscription(ctx, &pubsubpb.Subscription{
		Name:                  subPath,
		Topic:                 topicPath,
		Filter:                filter,
		EnableMessageOrdering: true,
		RetainAckedMessages:   true,
	})
	return err
}

// PublishBatch uses unary TopicAdminClient.Publish so outgoing x-goog-request-reason propagates cleanly.
func (t *gcpPubSubTransport) PublishBatch(ctx context.Context, topicPath string, messages []*pubsubpb.PubsubMessage) ([]string, error) {
	resp, err := t.client.TopicAdminClient.Publish(ctx, &pubsubpb.PublishRequest{
		Topic:    topicPath,
		Messages: messages,
	})
	if err != nil {
		return nil, err
	}
	return resp.MessageIds, nil
}

func (t *gcpPubSubTransport) Seek(ctx context.Context, subPath string, at time.Time) error {
	_, err := t.client.SubscriptionAdminClient.Seek(ctx, &pubsubpb.SeekRequest{
		Subscription: subPath,
		Target:       &pubsubpb.SeekRequest_Time{Time: timestamppb.New(at)},
	})
	return err
}

func (t *gcpPubSubTransport) Pull(ctx context.Context, subPath string, maxMessages int32) ([]*pubsubpb.ReceivedMessage, error) {
	resp, err := t.client.SubscriptionAdminClient.Pull(ctx, &pubsubpb.PullRequest{
		Subscription:      subPath,
		MaxMessages:       maxMessages,
		ReturnImmediately: true,
	})
	if err != nil {
		return nil, err
	}
	return resp.ReceivedMessages, nil
}

func (t *gcpPubSubTransport) Acknowledge(ctx context.Context, subPath string, ackIDs []string) error {
	return t.client.SubscriptionAdminClient.Acknowledge(ctx, &pubsubpb.AcknowledgeRequest{
		Subscription: subPath,
		AckIds:       ackIDs,
	})
}

type ClientOptions struct {
	ProjectID       string
	EventHubName    string
	PartitionCount  int
	MaxBatchBytes   int
	SchemaMode      core.SchemaMode
	BoundAuditActor *core.AuditActor
	PubSubClient    *pubsub.Client
	Transport       PubSubTransport
	ClientOptions   []option.ClientOption
}

type EventData struct {
	Body          []byte
	ContentType   string
	MessageID     string
	CorrelationID string
	Properties    map[string]string
}

type EventPositionKind int

const (
	EventPositionEarliest EventPositionKind = iota
	EventPositionLatest
	EventPositionOffset
	EventPositionSequenceNumber
	EventPositionEnqueuedTime
)

type EventPosition struct {
	Kind           EventPositionKind
	Offset         string
	SequenceNumber int64
	EnqueuedTime   time.Time
	Inclusive      bool
}

func EarliestEventPosition() EventPosition {
	return EventPosition{Kind: EventPositionEarliest, Inclusive: true}
}

func LatestEventPosition() EventPosition {
	return EventPosition{Kind: EventPositionLatest, Inclusive: false}
}

func FromOffset(offset string, inclusive bool) EventPosition {
	return EventPosition{Kind: EventPositionOffset, Offset: offset, Inclusive: inclusive}
}

func FromSequenceNumber(seq int64, inclusive bool) EventPosition {
	return EventPosition{Kind: EventPositionSequenceNumber, SequenceNumber: seq, Inclusive: inclusive}
}

func FromEnqueuedTime(t time.Time) EventPosition {
	return EventPosition{Kind: EventPositionEnqueuedTime, EnqueuedTime: t, Inclusive: true}
}

type ReceivedEvent struct {
	Body             []byte
	SequenceNumber   int64
	Offset           string
	EnqueuedTime     time.Time
	PartitionID      string
	PartitionKey     string
	MessageID        string
	CorrelationID    string
	ContentType      string
	Properties       map[string]string
	AckID            string
	SubscriptionPath string
}

type PartitionProperties struct {
	EventHubName               string
	PartitionID                string
	BeginningSequenceNumber    int64
	LastEnqueuedSequenceNumber int64
	LastEnqueuedOffset         string
	LastEnqueuedTime           time.Time
	IsEmpty                    bool
}

type EventDataBatch struct {
	eventHubName string
	partitionID  string
	partitionKey string
	maxBytes     int
	sizeBytes    int
	events       []EventData
}

func (b *EventDataBatch) TryAdd(ev EventData) error {
	delta := len(ev.Body) + 64
	if b.sizeBytes+delta > b.maxBytes {
		return &BridgeError{
			Code:       "MessageSizeExceeded",
			Message:    fmt.Sprintf("batch size %d exceeds max %d", b.sizeBytes+delta, b.maxBytes),
			StatusCode: http.StatusRequestEntityTooLarge,
			Sentinel:   ErrMessageSizeExceeded,
		}
	}
	b.events = append(b.events, ev)
	b.sizeBytes += delta
	return nil
}

func (b *EventDataBatch) Count() int          { return len(b.events) }
func (b *EventDataBatch) SizeInBytes() int    { return b.sizeBytes }
func (b *EventDataBatch) MaxSizeInBytes() int { return b.maxBytes }

type Client struct {
	*core.BridgeClient[*pubsub.Client]
	projectID      string
	eventHubName   string
	partitionCount int
	maxBatchBytes  int
	transport      PubSubTransport
	ownsClient     bool
	isClone        bool
	closeOnce      *sync.Once
	closeErr       *error
	rrCounter      *atomic.Uint64
	seqCounter     *atomic.Uint64
}

func newOfflinePubSubClient(ctx context.Context, projectID string, copts []option.ClientOption) (*pubsub.Client, error) {
	if len(copts) == 0 {
		endpoint := strings.TrimSpace(os.Getenv("PUBSUB_EMULATOR_HOST"))
		endpoint = strings.TrimPrefix(endpoint, "http://")
		endpoint = strings.TrimPrefix(endpoint, "https://")
		if endpoint == "" {
			endpoint = "127.0.0.1:1"
		}
		copts = []option.ClientOption{
			option.WithoutAuthentication(),
			option.WithEndpoint(endpoint),
			option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
		}
	}
	return pubsub.NewClient(ctx, projectID, copts...)
}

func NewClient(ctx context.Context, opts ClientOptions) (*Client, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	proj := strings.TrimSpace(opts.ProjectID)
	if proj == "" {
		proj = "gcp-migration-bridges"
	}
	pcount := opts.PartitionCount
	if pcount == 0 {
		pcount = DefaultPartitionCount
	}
	if pcount < 1 || pcount > 32 {
		return nil, &BridgeError{Code: "InvalidArgument", Message: "PartitionCount must be between 1 and 32", StatusCode: 400, Sentinel: ErrInvalidArgument}
	}
	maxBytes := opts.MaxBatchBytes
	if maxBytes == 0 {
		maxBytes = DefaultMaxBatchBytes
	}
	if maxBytes < 65 {
		return nil, &BridgeError{Code: "InvalidArgument", Message: "MaxBatchBytes must be >= 65", StatusCode: 400, Sentinel: ErrInvalidArgument}
	}

	ps := opts.PubSubClient
	owns := false
	if ps == nil {
		var err error
		ps, err = newOfflinePubSubClient(ctx, proj, opts.ClientOptions)
		if err != nil {
			return nil, err
		}
		owns = true
	}
	transport := opts.Transport
	if transport == nil {
		transport = &gcpPubSubTransport{client: ps}
	}

	var coreOpts []core.ClientOption
	if opts.SchemaMode != "" {
		coreOpts = append(coreOpts, core.WithSchemaMode(opts.SchemaMode))
	}
	if opts.BoundAuditActor != nil {
		coreOpts = append(coreOpts, core.WithBoundAuditActor(*opts.BoundAuditActor))
	}
	bc, err := core.NewBridgeClient(ps, coreOpts...)
	if err != nil {
		if owns {
			_ = ps.Close()
		}
		return nil, err
	}

	return &Client{
		BridgeClient:   bc,
		projectID:      proj,
		eventHubName:   strings.TrimSpace(opts.EventHubName),
		partitionCount: pcount,
		maxBatchBytes:  maxBytes,
		transport:      transport,
		ownsClient:     owns,
		closeOnce:      &sync.Once{},
		closeErr:       new(error),
		rrCounter:      &atomic.Uint64{},
		seqCounter:     &atomic.Uint64{},
	}, nil
}

func (c *Client) ProjectID() string   { return c.projectID }
func (c *Client) PartitionCount() int { return c.partitionCount }

func (c *Client) ForAuditActor(actor core.AuditActor) *Client {
	return &Client{
		BridgeClient:   c.BridgeClient.WithBoundAuditActor(actor),
		projectID:      c.projectID,
		eventHubName:   c.eventHubName,
		partitionCount: c.partitionCount,
		maxBatchBytes:  c.maxBatchBytes,
		transport:      c.transport,
		ownsClient:     false,
		isClone:        true,
		closeOnce:      &sync.Once{},
		closeErr:       new(error),
		rrCounter:      c.rrCounter,
		seqCounter:     c.seqCounter,
	}
}

func (c *Client) Close() error {
	if c.isClone || !c.ownsClient || c.Native() == nil {
		return nil
	}
	c.closeOnce.Do(func() {
		*c.closeErr = c.Native().Close()
	})
	return *c.closeErr
}

func (c *Client) TopicPath(hub string) (string, error) {
	h := c.resolveHub(hub)
	if h == "" {
		return "", &BridgeError{Code: "InvalidArgument", Message: "eventHubName must not be empty", StatusCode: 400, Sentinel: ErrInvalidArgument}
	}
	return fmt.Sprintf("projects/%s/topics/eh-%s", c.projectID, sanitizePubSubID(h)), nil
}

func (c *Client) SubscriptionPath(hub, consumerGroup, partitionID string) (string, error) {
	h := c.resolveHub(hub)
	if h == "" {
		return "", &BridgeError{Code: "InvalidArgument", Message: "eventHubName must not be empty", StatusCode: 400, Sentinel: ErrInvalidArgument}
	}
	pid, err := c.validatePartitionID(partitionID)
	if err != nil {
		return "", err
	}
	cg := normalizeConsumerGroup(consumerGroup)
	return fmt.Sprintf("projects/%s/subscriptions/eh-%s-cg-%s-p%s", c.projectID, sanitizePubSubID(h), cg, pid), nil
}

func (c *Client) GetPartitionIds(hub string) ([]string, error) {
	if c.resolveHub(hub) == "" {
		return nil, &BridgeError{Code: "InvalidArgument", Message: "eventHubName must not be empty", StatusCode: 400, Sentinel: ErrInvalidArgument}
	}
	out := make([]string, c.partitionCount)
	for i := 0; i < c.partitionCount; i++ {
		out[i] = strconv.Itoa(i)
	}
	return out, nil
}

func (c *Client) GetPartitionProperties(hub, partitionID string) (*PartitionProperties, error) {
	h := c.resolveHub(hub)
	if h == "" {
		return nil, &BridgeError{Code: "InvalidArgument", Message: "eventHubName must not be empty", StatusCode: 400, Sentinel: ErrInvalidArgument}
	}
	pid, err := c.validatePartitionID(partitionID)
	if err != nil {
		return nil, err
	}
	last := int64(c.seqCounter.Load())
	return &PartitionProperties{
		EventHubName:               h,
		PartitionID:                pid,
		BeginningSequenceNumber:    0,
		LastEnqueuedSequenceNumber: last,
		LastEnqueuedOffset:         strconv.FormatInt(last, 10),
		LastEnqueuedTime:           time.Now().UTC(),
		IsEmpty:                    last == 0,
	}, nil
}

func (c *Client) NewEventDataBatch(hub, partitionID, partitionKey string, maxBytes int) (*EventDataBatch, error) {
	h := c.resolveHub(hub)
	if h == "" {
		return nil, &BridgeError{Code: "InvalidArgument", Message: "eventHubName must not be empty", StatusCode: 400, Sentinel: ErrInvalidArgument}
	}
	var pid string
	if partitionID != "" {
		var err error
		pid, err = c.validatePartitionID(partitionID)
		if err != nil {
			return nil, err
		}
	}
	capBytes := c.maxBatchBytes
	if maxBytes > 0 && maxBytes < capBytes {
		capBytes = maxBytes
	}
	return &EventDataBatch{
		eventHubName: h,
		partitionID:  pid,
		partitionKey: partitionKey,
		maxBytes:     capBytes,
	}, nil
}

func (c *Client) SendBatch(ctx context.Context, batch *EventDataBatch) ([]string, error) {
	if batch == nil {
		return nil, &BridgeError{Code: "InvalidArgument", Message: "batch must not be nil", StatusCode: 400, Sentinel: ErrInvalidArgument}
	}
	if len(batch.events) == 0 {
		return nil, nil
	}
	return c.SendEvents(ctx, batch.eventHubName, batch.events, batch.partitionID, batch.partitionKey)
}

func (c *Client) SendEvents(ctx context.Context, hub string, events []EventData, partitionID, partitionKey string) ([]string, error) {
	if len(events) == 0 {
		return nil, nil
	}
	topicPath, err := c.TopicPath(hub)
	if err != nil {
		return nil, err
	}
	h := c.resolveHub(hub)

	var resolvedPart string
	if partitionID != "" {
		resolvedPart, err = c.validatePartitionID(partitionID)
		if err != nil {
			return nil, err
		}
	} else if partitionKey != "" {
		sum := crc32.ChecksumIEEE([]byte(partitionKey))
		resolvedPart = strconv.Itoa(int(sum % uint32(c.partitionCount)))
	} else {
		idx := (c.rrCounter.Add(1) - 1) % uint64(c.partitionCount)
		resolvedPart = strconv.FormatUint(idx, 10)
	}

	headers := c.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "eventhubs.SendBatch"})
	ctx = withOutgoingAuditMetadata(ctx, headers)

	total := 0
	msgs := make([]*pubsubpb.PubsubMessage, 0, len(events))
	for _, ev := range events {
		total += len(ev.Body) + 64
		if total > c.maxBatchBytes {
			return nil, &BridgeError{
				Code:       "MessageSizeExceeded",
				Message:    fmt.Sprintf("event batch exceeds max size %d bytes", c.maxBatchBytes),
				StatusCode: http.StatusRequestEntityTooLarge,
				Sentinel:   ErrMessageSizeExceeded,
			}
		}
		attrs := make(map[string]string, len(headers.PubSubAttributes)+len(ev.Properties)+8)
		maps.Copy(attrs, headers.PubSubAttributes)
		attrs["_eh_hub"] = h
		attrs["_eh_part"] = resolvedPart
		if ev.ContentType != "" {
			attrs["content-type"] = ev.ContentType
		}
		if ev.MessageID != "" {
			attrs["ce-id"] = ev.MessageID
		}
		if ev.CorrelationID != "" {
			attrs["correlation-id"] = ev.CorrelationID
		}
		for k, v := range ev.Properties {
			if k != "" && !isInternalAttr(k) {
				attrs[k] = v
			}
		}
		if partitionKey != "" {
			attrs["_eh_pk"] = partitionKey
		}
		msgs = append(msgs, &pubsubpb.PubsubMessage{
			Data:        ev.Body,
			Attributes:  attrs,
			OrderingKey: partitionKey,
		})
	}

	ids, err := c.transport.PublishBatch(ctx, topicPath, msgs)
	if err != nil {
		return nil, MapPubSubError(err)
	}
	return ids, nil
}

func (c *Client) ReceiveFromPartition(
	ctx context.Context,
	hub, consumerGroup, partitionID string,
	maxEvents int,
	start EventPosition,
) ([]ReceivedEvent, error) {
	subPath, err := c.SubscriptionPath(hub, consumerGroup, partitionID)
	if err != nil {
		return nil, err
	}
	pid, _ := c.validatePartitionID(partitionID)
	if maxEvents <= 0 {
		maxEvents = 100
	}

	headers := c.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "eventhubs.ReceivePartition"})
	ctx = withOutgoingAuditMetadata(ctx, headers)

	if target, ok := resolveSeekTime(start); ok {
		if err := c.transport.Seek(ctx, subPath, target); err != nil {
			return nil, MapPubSubError(err)
		}
	}

	raw, err := c.transport.Pull(ctx, subPath, int32(maxEvents))
	if err != nil {
		if isDeadlineError(err) {
			return []ReceivedEvent{}, nil
		}
		return nil, MapPubSubError(err)
	}

	out := make([]ReceivedEvent, 0, len(raw))
	for _, rm := range raw {
		if rm.Message == nil {
			continue
		}
		msg := rm.Message
		if part, ok := msg.Attributes["_eh_part"]; ok && part != "" && part != pid {
			continue
		}
		enqueued := time.Now().UTC()
		if msg.PublishTime != nil {
			enqueued = msg.PublishTime.AsTime().UTC()
		}
		var seq int64
		if rawSeq := msg.Attributes["_eh_seq"]; rawSeq != "" {
			if parsed, perr := strconv.ParseInt(strings.TrimSpace(rawSeq), 10, 64); perr == nil && parsed > 0 {
				seq = parsed
			}
		}
		if seq <= 0 {
			seq = c.nextSeq(enqueued)
		}
		offset := msg.Attributes["_eh_offset"]
		if offset == "" {
			offset = fmt.Sprintf("%019d", seq)
		}
		if !matchesPosition(start, seq, offset, enqueued) {
			continue
		}
		props := make(map[string]string)
		for k, v := range msg.Attributes {
			if strings.HasPrefix(k, "_eh_prop_") {
				if propKey := strings.TrimPrefix(k, "_eh_prop_"); propKey != "" {
					props[propKey] = v
				}
			} else if !isInternalAttr(k) {
				props[k] = v
			}
		}
		pk := msg.Attributes["_eh_pk"]
		if pk == "" {
			pk = msg.OrderingKey
		}
		mid := msg.Attributes["ce-id"]
		if mid == "" {
			mid = msg.Attributes["_eh_mid"]
		}
		cid := msg.Attributes["correlation-id"]
		if cid == "" {
			cid = msg.Attributes["_eh_cid"]
		}
		ct := msg.Attributes["content-type"]
		if ct == "" {
			ct = msg.Attributes["_eh_ct"]
		}
		out = append(out, ReceivedEvent{
			Body:             msg.Data,
			SequenceNumber:   seq,
			Offset:           offset,
			EnqueuedTime:     enqueued,
			PartitionID:      pid,
			PartitionKey:     pk,
			MessageID:        mid,
			CorrelationID:    cid,
			ContentType:      ct,
			Properties:       props,
			AckID:            rm.AckId,
			SubscriptionPath: subPath,
		})
	}
	return out, nil
}

func (c *Client) UpdateCheckpoint(ctx context.Context, ev ReceivedEvent) error {
	if ev.AckID == "" || ev.SubscriptionPath == "" {
		return nil
	}
	headers := c.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "eventhubs.Checkpoint"})
	ctx = withOutgoingAuditMetadata(ctx, headers)
	if err := c.transport.Acknowledge(ctx, ev.SubscriptionPath, []string{ev.AckID}); err != nil {
		return MapPubSubError(err)
	}
	return nil
}

func (c *Client) resolveHub(hub string) string {
	h := strings.TrimSpace(hub)
	if h == "" {
		return c.eventHubName
	}
	return h
}

func (c *Client) validatePartitionID(partitionID string) (string, error) {
	idx, err := strconv.Atoi(strings.TrimSpace(partitionID))
	if err != nil || idx < 0 || idx >= c.partitionCount {
		return "", &BridgeError{
			Code:       "InvalidArgument",
			Message:    fmt.Sprintf("invalid partitionId %q for %d partitions", partitionID, c.partitionCount),
			StatusCode: 400,
			Sentinel:   ErrInvalidArgument,
		}
	}
	return strconv.Itoa(idx), nil
}

func (c *Client) nextSeq(enqueued time.Time) int64 {
	ms := enqueued.UnixMilli() - ehEpochMs
	if ms < 0 {
		ms = 0
	}
	low19 := c.seqCounter.Add(1) & 0x7FFFF
	return (ms << 19) | int64(low19)
}

func resolveSeekTime(pos EventPosition) (time.Time, bool) {
	switch pos.Kind {
	case EventPositionEarliest:
		return time.Unix(0, 0).UTC(), true
	case EventPositionLatest:
		return time.Now().UTC(), true
	case EventPositionEnqueuedTime:
		return pos.EnqueuedTime.UTC(), true
	case EventPositionOffset:
		seq, err := strconv.ParseInt(strings.TrimSpace(pos.Offset), 10, 64)
		if err != nil {
			return time.Time{}, false
		}
		return seekTimeFromSeq(seq), true
	case EventPositionSequenceNumber:
		return seekTimeFromSeq(pos.SequenceNumber), true
	default:
		return time.Time{}, false
	}
}

func seekTimeFromSeq(seq int64) time.Time {
	if seq < 0 {
		return time.Unix(0, 0).UTC()
	}
	ms := ehEpochMs
	if seq > 0 {
		ms = (seq >> 19) + ehEpochMs
	}
	targetMs := ms - 1
	if targetMs < 0 {
		targetMs = 0
	}
	return time.UnixMilli(targetMs).UTC()
}

func isInternalAttr(k string) bool {
	if k == "ce-actorsubject" || k == "ce-id" || k == "content-type" || k == "correlation-id" {
		return true
	}
	for _, p := range []string{"_bridge_", "googclient_", "x-bridge-", "_t.", "_eh_"} {
		if strings.HasPrefix(k, p) {
			return true
		}
	}
	return false
}

func matchesPosition(pos EventPosition, seq int64, offset string, enqueued time.Time) bool {
	switch pos.Kind {
	case EventPositionSequenceNumber:
		if pos.Inclusive {
			return seq >= pos.SequenceNumber
		}
		return seq > pos.SequenceNumber
	case EventPositionOffset:
		cur, _ := strconv.ParseInt(offset, 10, 64)
		tgt, _ := strconv.ParseInt(pos.Offset, 10, 64)
		if pos.Inclusive {
			return cur >= tgt
		}
		return cur > tgt
	case EventPositionEnqueuedTime:
		return !enqueued.Before(pos.EnqueuedTime)
	default:
		return true
	}
}

func normalizeConsumerGroup(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.EqualFold(trimmed, DefaultConsumerGroup) {
		return "default"
	}
	return sanitizePubSubID(strings.TrimLeft(trimmed, "$"))
}

func sanitizePubSubID(s string) string {
	lower := strings.ToLower(strings.TrimSpace(s))
	var out strings.Builder
	out.Grow(len(lower))
	for i := 0; i < len(lower); i++ {
		c := lower[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' {
			out.WriteByte(c)
		} else {
			out.WriteByte('-')
		}
	}
	res := strings.Trim(out.String(), "-")
	if res == "" {
		return "default"
	}
	return res
}

func isDeadlineError(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if st, ok := status.FromError(err); ok {
		return st.Code() == codes.DeadlineExceeded
	}
	return false
}

func withOutgoingAuditMetadata(ctx context.Context, headers core.AuditHeaders) context.Context {
	if headers.RequestReason == "" {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, core.MetadataRequestReason, headers.RequestReason)
}

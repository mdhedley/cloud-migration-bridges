package awskinesis

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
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
	DefaultVirtualShardCount = 4
	DefaultMaxRecordBytes    = 1_048_576
	MaxBatchRecords          = 500
	MaxBatchBytes            = 5 * 1024 * 1024
	defaultIteratorSecret    = "gcp-migration-bridges-stage2-kinesis-iter-secret"
	iteratorTTL              = 300 * time.Second
)

type PubSubTransport interface {
	Publish(ctx context.Context, topicPath string, data []byte, attrs map[string]string, orderingKey string) (string, error)
	Pull(ctx context.Context, subPath string, maxMessages int32) ([]*pubsubpb.ReceivedMessage, error)
	Acknowledge(ctx context.Context, subPath string, ackIDs []string) error
	ModifyAckDeadline(ctx context.Context, subPath string, ackIDs []string, seconds int32) error
	Seek(ctx context.Context, subPath string, at time.Time) error
}

type gcpPubSubTransport struct {
	client *pubsub.Client
}

// Publish uses unary TopicAdminClient.Publish so outgoing x-goog-request-reason metadata propagates on every RPC.
func (t *gcpPubSubTransport) Publish(ctx context.Context, topicPath string, data []byte, attrs map[string]string, orderingKey string) (string, error) {
	resp, err := t.client.TopicAdminClient.Publish(ctx, &pubsubpb.PublishRequest{
		Topic: topicPath,
		Messages: []*pubsubpb.PubsubMessage{
			{
				Data:        data,
				Attributes:  attrs,
				OrderingKey: orderingKey,
			},
		},
	})
	if err != nil {
		return "", err
	}
	if len(resp.MessageIds) > 0 {
		return resp.MessageIds[0], nil
	}
	return "", nil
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

func (t *gcpPubSubTransport) ModifyAckDeadline(ctx context.Context, subPath string, ackIDs []string, seconds int32) error {
	return t.client.SubscriptionAdminClient.ModifyAckDeadline(ctx, &pubsubpb.ModifyAckDeadlineRequest{
		Subscription:       subPath,
		AckIds:             ackIDs,
		AckDeadlineSeconds: seconds,
	})
}

func (t *gcpPubSubTransport) Seek(ctx context.Context, subPath string, at time.Time) error {
	_, err := t.client.SubscriptionAdminClient.Seek(ctx, &pubsubpb.SeekRequest{
		Subscription: subPath,
		Target:       &pubsubpb.SeekRequest_Time{Time: timestamppb.New(at)},
	})
	return err
}

type Config struct {
	ProjectID         string
	AWSRegion         string
	AWSAccountID      string
	VirtualShardCount int
	MaxRecordBytes    int
	ConsumerName      string
	IteratorSecret    string
	SchemaMode        core.SchemaMode
	BoundAuditActor   *core.AuditActor
	PubSubClient      *pubsub.Client
	Transport         PubSubTransport
	ClientOptions     []option.ClientOption
}

type PutRecordInput struct {
	StreamName      string
	PartitionKey    string
	Data            []byte
	ExplicitHashKey string
}

type PutRecordOutput struct {
	ShardID        string
	SequenceNumber string
	EncryptionType string
}

type PutRecordsEntry struct {
	PartitionKey    string
	Data            []byte
	ExplicitHashKey string
}

type PutRecordsInput struct {
	StreamName string
	Records    []PutRecordsEntry
}

type PutRecordsResultEntry struct {
	ShardID        string
	SequenceNumber string
	ErrorCode      string
	ErrorMessage   string
}

type PutRecordsOutput struct {
	FailedRecordCount int
	Records           []PutRecordsResultEntry
	EncryptionType    string
}

type GetShardIteratorInput struct {
	StreamName             string
	ShardID                string
	ShardIteratorType      string
	StartingSequenceNumber string
	Timestamp              *time.Time
	ConsumerName           string
}

type Record struct {
	SequenceNumber              string
	ApproximateArrivalTimestamp time.Time
	Data                        []byte
	PartitionKey                string
	EncryptionType              string
}

type GetRecordsInput struct {
	ShardIterator string
	Limit         int
}

type GetRecordsOutput struct {
	Records            []Record
	NextShardIterator  string
	MillisBehindLatest int64
}

type SubscribeToShardInput struct {
	ConsumerARN            string
	ShardID                string
	ShardIteratorType      string
	StartingSequenceNumber string
	Timestamp              *time.Time
	MaxBatches             int
}

type SubscribeToShardEvent struct {
	Records                    []Record
	ContinuationSequenceNumber string
	MillisBehindLatest         int64
}

type ackBatch struct {
	subPath string
	ackIDs  []string
}

type iteratorToken struct {
	V   int    `json:"v"`
	S   string `json:"s"`
	Sh  string `json:"sh"`
	C   string `json:"c"`
	T   string `json:"t"`
	Seq string `json:"seq,omitempty"`
	Ack string `json:"ack,omitempty"`
	Exp int64  `json:"exp"`
}

type Client struct {
	*core.BridgeClient[*pubsub.Client]
	projectID      string
	awsRegion      string
	awsAccountID   string
	ring           *ShardRing
	maxRecordBytes int
	consumerName   string
	iteratorSecret []byte
	transport      PubSubTransport
	ownsClient     bool
	isClone        bool
	closeOnce      *sync.Once
	closeErr       error

	ackMu       *sync.Mutex
	pendingAcks map[string]ackBatch
	seqCounter  *atomic.Uint64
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

func NewClient(ctx context.Context, cfg Config) (*Client, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	proj := strings.TrimSpace(cfg.ProjectID)
	if proj == "" {
		proj = "gcp-migration-bridges"
	}
	awsReg := strings.TrimSpace(cfg.AWSRegion)
	if awsReg == "" {
		awsReg = "us-east-1"
	}
	awsAcct := strings.TrimSpace(cfg.AWSAccountID)
	if awsAcct == "" {
		awsAcct = "000000000000"
	}
	shards := cfg.VirtualShardCount
	if shards <= 0 {
		shards = DefaultVirtualShardCount
	}
	maxRec := cfg.MaxRecordBytes
	if maxRec <= 0 {
		maxRec = DefaultMaxRecordBytes
	}
	cname := strings.TrimSpace(cfg.ConsumerName)
	if cname == "" {
		cname = "default"
	}
	sec := cfg.IteratorSecret
	if sec == "" {
		sec = defaultIteratorSecret
	}

	ps := cfg.PubSubClient
	owns := false
	if ps == nil {
		var err error
		ps, err = newOfflinePubSubClient(ctx, proj, cfg.ClientOptions)
		if err != nil {
			return nil, fmt.Errorf("awskinesis: create pubsub client: %w", err)
		}
		owns = true
	}

	var coreOpts []core.ClientOption
	if cfg.SchemaMode != "" {
		coreOpts = append(coreOpts, core.WithSchemaMode(cfg.SchemaMode))
	}
	if cfg.BoundAuditActor != nil {
		coreOpts = append(coreOpts, core.WithBoundAuditActor(*cfg.BoundAuditActor))
	}
	bc, err := core.NewBridgeClient(ps, coreOpts...)
	if err != nil {
		if owns {
			_ = ps.Close()
		}
		return nil, err
	}

	tr := cfg.Transport
	if tr == nil {
		tr = &gcpPubSubTransport{client: ps}
	}

	return &Client{
		BridgeClient:   bc,
		projectID:      proj,
		awsRegion:      awsReg,
		awsAccountID:   awsAcct,
		ring:           NewShardRing(shards),
		maxRecordBytes: maxRec,
		consumerName:   cname,
		iteratorSecret: []byte(sec),
		transport:      tr,
		ownsClient:     owns,
		closeOnce:      &sync.Once{},
		ackMu:          &sync.Mutex{},
		pendingAcks:    make(map[string]ackBatch),
		seqCounter:     &atomic.Uint64{},
	}, nil
}

func (c *Client) Close() error {
	if c.isClone || !c.ownsClient || c.Native() == nil {
		return nil
	}
	c.closeOnce.Do(func() {
		c.closeErr = c.Native().Close()
	})
	return c.closeErr
}

func (c *Client) ForAuditActor(actor core.AuditActor) *Client {
	return &Client{
		BridgeClient:   c.BridgeClient.WithBoundAuditActor(actor),
		projectID:      c.projectID,
		awsRegion:      c.awsRegion,
		awsAccountID:   c.awsAccountID,
		ring:           c.ring,
		maxRecordBytes: c.maxRecordBytes,
		consumerName:   c.consumerName,
		iteratorSecret: c.iteratorSecret,
		transport:      c.transport,
		ownsClient:     false,
		isClone:        true,
		closeOnce:      c.closeOnce,
		ackMu:          c.ackMu,
		pendingAcks:    c.pendingAcks,
		seqCounter:     c.seqCounter,
	}
}

func (c *Client) WithAuditActor(actor core.AuditActor) *Client {
	return c.ForAuditActor(actor)
}

func (c *Client) ShardRing() *ShardRing { return c.ring }

func (c *Client) ListShards(streamName string) ([]ShardDescriptor, error) {
	if strings.TrimSpace(streamName) == "" {
		return nil, &BridgeError{Code: "ValidationException", Message: "StreamName is required", StatusCode: 400}
	}
	return c.ring.Shards(), nil
}

func (c *Client) PutRecord(ctx context.Context, in PutRecordInput) (PutRecordOutput, error) {
	if strings.TrimSpace(in.StreamName) == "" {
		return PutRecordOutput{}, &BridgeError{Code: "ValidationException", Message: "StreamName is required", StatusCode: 400}
	}
	preps, err := c.validateAndPrepare(in.PartitionKey, in.Data, in.ExplicitHashKey)
	if err != nil {
		return PutRecordOutput{}, err
	}
	ctxWithAudit, baseAttrs := c.auditContextAndAttrs(ctx, "PutRecord")
	topic := c.topicPath(in.StreamName)

	var firstShard, firstSeq string
	for i, pr := range preps {
		seq := FormatSequenceNumber(pr.shardIdx, time.Now().UTC().UnixMilli(), c.seqCounter.Add(1))
		attrs := maps.Clone(baseAttrs)
		if attrs == nil {
			attrs = make(map[string]string)
		}
		attrs["_kin_shard"] = pr.shardID
		attrs["_kin_seq"] = seq
		if pr.ehk != "" {
			attrs["_kin_ehk"] = pr.ehk
		}
		if _, err := c.transport.Publish(ctxWithAudit, topic, pr.data, attrs, pr.pk); err != nil {
			return PutRecordOutput{}, MapPubSubError(err)
		}
		if i == 0 {
			firstShard = pr.shardID
			firstSeq = seq
		}
	}
	return PutRecordOutput{ShardID: firstShard, SequenceNumber: firstSeq, EncryptionType: "KMS"}, nil
}

func (c *Client) PutRecords(ctx context.Context, in PutRecordsInput) (PutRecordsOutput, error) {
	if strings.TrimSpace(in.StreamName) == "" {
		return PutRecordsOutput{}, &BridgeError{Code: "ValidationException", Message: "StreamName is required", StatusCode: 400}
	}
	if len(in.Records) == 0 || len(in.Records) > MaxBatchRecords {
		return PutRecordsOutput{}, &BridgeError{Code: "ValidationException", Message: "PutRecords requires 1..500 records", StatusCode: 400}
	}
	total := 0
	preparedEntries := make([][]preparedRec, len(in.Records))
	for i, entry := range in.Records {
		total += len(entry.Data) + len(entry.PartitionKey)
		prep, err := c.validateAndPrepare(entry.PartitionKey, entry.Data, entry.ExplicitHashKey)
		if err != nil {
			return PutRecordsOutput{}, err
		}
		preparedEntries[i] = prep
	}
	if total > MaxBatchBytes {
		return PutRecordsOutput{}, &BridgeError{Code: "InvalidArgumentException", Message: "PutRecords batch exceeds 5 MiB", StatusCode: 400}
	}

	ctxWithAudit, baseAttrs := c.auditContextAndAttrs(ctx, "PutRecords")
	topic := c.topicPath(in.StreamName)
	results := make([]PutRecordsResultEntry, len(in.Records))
	failed := 0

	for i, preps := range preparedEntries {
		var firstShard, firstSeq string
		var pubErr error
		for j, pr := range preps {
			seq := FormatSequenceNumber(pr.shardIdx, time.Now().UTC().UnixMilli(), c.seqCounter.Add(1))
			attrs := maps.Clone(baseAttrs)
			if attrs == nil {
				attrs = make(map[string]string)
			}
			attrs["_kin_shard"] = pr.shardID
			attrs["_kin_seq"] = seq
			if pr.ehk != "" {
				attrs["_kin_ehk"] = pr.ehk
			}
			if _, err := c.transport.Publish(ctxWithAudit, topic, pr.data, attrs, pr.pk); err != nil {
				pubErr = MapPubSubError(err)
				break
			}
			if j == 0 {
				firstShard = pr.shardID
				firstSeq = seq
			}
		}
		if pubErr != nil {
			failed++
			code := "InternalFailure"
			if be, ok := pubErr.(*BridgeError); ok {
				code = be.Code
			}
			results[i] = PutRecordsResultEntry{ErrorCode: code, ErrorMessage: pubErr.Error()}
		} else {
			results[i] = PutRecordsResultEntry{ShardID: firstShard, SequenceNumber: firstSeq}
		}
	}
	return PutRecordsOutput{FailedRecordCount: failed, Records: results, EncryptionType: "KMS"}, nil
}

func (c *Client) GetShardIterator(ctx context.Context, in GetShardIteratorInput) (string, error) {
	if strings.TrimSpace(in.StreamName) == "" {
		return "", &BridgeError{Code: "ValidationException", Message: "StreamName is required", StatusCode: 400}
	}
	shIdx, ok := ParseShardIndex(in.ShardID)
	if !ok || shIdx >= c.ring.Count {
		return "", &BridgeError{Code: "InvalidArgumentException", Message: "Invalid ShardId", StatusCode: 400}
	}
	cname := in.ConsumerName
	if cname == "" {
		cname = c.consumerName
	}
	sub := c.subscriptionPath(in.StreamName, cname, shIdx)

	var seekAt time.Time
	switch in.ShardIteratorType {
	case "LATEST":
		seekAt = time.Now().UTC()
	case "TRIM_HORIZON":
		seekAt = time.Now().UTC().Add(-24 * time.Hour)
	case "AT_TIMESTAMP":
		if in.Timestamp == nil || in.Timestamp.IsZero() {
			return "", &BridgeError{Code: "InvalidArgumentException", Message: "Timestamp required for AT_TIMESTAMP", StatusCode: 400}
		}
		seekAt = in.Timestamp.UTC()
	case "AT_SEQUENCE_NUMBER", "AFTER_SEQUENCE_NUMBER":
		if in.StartingSequenceNumber == "" {
			return "", &BridgeError{Code: "InvalidArgumentException", Message: "StartingSequenceNumber required", StatusCode: 400}
		}
		if _, ms, _, ok := ParseSequenceNumber(in.StartingSequenceNumber); ok && ms > 0 {
			seekAt = time.UnixMilli(ms - 1000).UTC()
		}
	default:
		return "", &BridgeError{Code: "InvalidArgumentException", Message: "Unsupported ShardIteratorType", StatusCode: 400}
	}

	if !seekAt.IsZero() {
		auditCtx, _ := c.auditContextAndAttrs(ctx, "GetShardIterator")
		_ = c.transport.Seek(auditCtx, sub, seekAt)
	}

	return c.sealIterator(iteratorToken{
		V:   1,
		S:   strings.TrimSpace(in.StreamName),
		Sh:  in.ShardID,
		C:   cname,
		T:   in.ShardIteratorType,
		Seq: in.StartingSequenceNumber,
		Exp: time.Now().UTC().Add(iteratorTTL).Unix(),
	})
}

func (c *Client) GetRecords(ctx context.Context, in GetRecordsInput) (GetRecordsOutput, error) {
	limit := in.Limit
	if limit == 0 {
		limit = 100
	}
	if limit < 1 || limit > 10000 {
		return GetRecordsOutput{}, &BridgeError{Code: "InvalidArgumentException", Message: "Limit must be 1..10000", StatusCode: 400}
	}
	tok, err := c.unsealIterator(in.ShardIterator)
	if err != nil {
		return GetRecordsOutput{}, err
	}
	shIdx, ok := ParseShardIndex(tok.Sh)
	if !ok {
		return GetRecordsOutput{}, &BridgeError{Code: "InvalidArgumentException", Message: "Invalid ShardId", StatusCode: 400}
	}
	sub := c.subscriptionPath(tok.S, tok.C, shIdx)
	auditCtx, _ := c.auditContextAndAttrs(ctx, "GetRecords")

	if tok.Ack != "" {
		c.ackMu.Lock()
		batch, exists := c.pendingAcks[tok.Ack]
		delete(c.pendingAcks, tok.Ack)
		c.ackMu.Unlock()
		if exists && len(batch.ackIDs) > 0 {
			if err := c.transport.Acknowledge(auditCtx, batch.subPath, batch.ackIDs); err != nil {
				return GetRecordsOutput{}, MapPubSubError(err)
			}
		}
	}

	msgs, err := c.transport.Pull(auditCtx, sub, int32(limit))
	if err != nil {
		if status.Code(err) == codes.DeadlineExceeded || errors.Is(err, context.DeadlineExceeded) {
			msgs = nil
		} else {
			return GetRecordsOutput{}, MapPubSubError(err)
		}
	}

	lastSeq := tok.Seq
	records := make([]Record, 0, len(msgs))
	ackIDs := make([]string, 0, len(msgs))
	for _, rm := range msgs {
		if rm.Message == nil {
			continue
		}
		seq := rm.Message.Attributes["_kin_seq"]
		if seq == "" {
			seq = rm.Message.MessageId
		}
		if tok.T == "AT_SEQUENCE_NUMBER" && lastSeq != "" && seq < lastSeq {
			continue
		}
		if tok.T == "AFTER_SEQUENCE_NUMBER" && lastSeq != "" && seq <= lastSeq {
			continue
		}
		ts := time.Now().UTC()
		if rm.Message.PublishTime != nil {
			ts = rm.Message.PublishTime.AsTime().UTC()
		}
		records = append(records, Record{
			SequenceNumber:              seq,
			ApproximateArrivalTimestamp: ts,
			Data:                        rm.Message.Data,
			PartitionKey:                rm.Message.OrderingKey,
			EncryptionType:              "KMS",
		})
		if rm.AckId != "" {
			ackIDs = append(ackIDs, rm.AckId)
		}
		lastSeq = seq
	}

	nextAck := ""
	if len(ackIDs) > 0 {
		_ = c.transport.ModifyAckDeadline(auditCtx, sub, ackIDs, 60)
		nextAck = fmt.Sprintf("ack-%d", c.seqCounter.Add(1))
		c.ackMu.Lock()
		c.pendingAcks[nextAck] = ackBatch{subPath: sub, ackIDs: ackIDs}
		c.ackMu.Unlock()
	}

	nextType := tok.T
	if len(records) > 0 {
		nextType = "AFTER_SEQUENCE_NUMBER"
	}
	nextIter, err := c.sealIterator(iteratorToken{
		V:   1,
		S:   tok.S,
		Sh:  tok.Sh,
		C:   tok.C,
		T:   nextType,
		Seq: lastSeq,
		Ack: nextAck,
		Exp: time.Now().UTC().Add(iteratorTTL).Unix(),
	})
	if err != nil {
		return GetRecordsOutput{}, err
	}
	return GetRecordsOutput{Records: records, NextShardIterator: nextIter, MillisBehindLatest: 0}, nil
}

func extractConsumerName(consumerARN string) (streamName, consumerName string, err error) {
	idx := strings.Index(consumerARN, "/consumer/")
	if idx <= 0 {
		return "", "", &BridgeError{Code: "ValidationException", Message: "Invalid ConsumerARN", StatusCode: 400}
	}
	streamPart := consumerARN[:idx]
	rest := consumerARN[idx+len("/consumer/"):]
	if colon := strings.LastIndexByte(rest, ':'); colon > 0 {
		consumerName = rest[:colon]
	} else {
		consumerName = rest
	}
	consumerName = strings.TrimSpace(consumerName)
	sIdx := strings.Index(streamPart, ":stream/")
	if sIdx < 0 {
		return "", "", &BridgeError{Code: "ValidationException", Message: "Invalid ConsumerARN stream", StatusCode: 400}
	}
	streamName = streamPart[sIdx+len(":stream/"):]
	if slash := strings.IndexByte(streamName, '/'); slash >= 0 {
		streamName = streamName[:slash]
	}
	streamName = strings.TrimSpace(streamName)
	if streamName == "" || consumerName == "" {
		return "", "", &BridgeError{Code: "ValidationException", Message: "Invalid ConsumerARN", StatusCode: 400}
	}
	return streamName, consumerName, nil
}

func (c *Client) SubscribeToShard(ctx context.Context, in SubscribeToShardInput) ([]SubscribeToShardEvent, error) {
	streamName, cname, err := extractConsumerName(in.ConsumerARN)
	if err != nil {
		return nil, err
	}
	itType := strings.TrimSpace(in.ShardIteratorType)
	if itType == "" {
		itType = "TRIM_HORIZON"
	}
	maxBatches := in.MaxBatches
	if maxBatches <= 0 {
		maxBatches = 1
	}
	iter, err := c.GetShardIterator(ctx, GetShardIteratorInput{
		StreamName:             streamName,
		ShardID:                in.ShardID,
		ShardIteratorType:      itType,
		StartingSequenceNumber: in.StartingSequenceNumber,
		Timestamp:              in.Timestamp,
		ConsumerName:           cname,
	})
	if err != nil {
		return nil, err
	}
	events := make([]SubscribeToShardEvent, 0, maxBatches)
	for i := 0; i < maxBatches; i++ {
		batch, err := c.GetRecords(ctx, GetRecordsInput{ShardIterator: iter, Limit: 100})
		if err != nil {
			return nil, err
		}
		iter = batch.NextShardIterator
		contSeq := in.StartingSequenceNumber
		if len(batch.Records) > 0 {
			contSeq = batch.Records[len(batch.Records)-1].SequenceNumber
		} else if contSeq == "" {
			contSeq = "0"
		}
		events = append(events, SubscribeToShardEvent{
			Records:                    batch.Records,
			ContinuationSequenceNumber: contSeq,
			MillisBehindLatest:         batch.MillisBehindLatest,
		})
	}
	return events, nil
}

type preparedRec struct {
	shardIdx int
	shardID  string
	pk       string
	ehk      string
	data     []byte
}

func (c *Client) validateAndPrepare(pk string, data []byte, ehk string) ([]preparedRec, error) {
	if pk == "" || len(pk) > 256 {
		return nil, &BridgeError{Code: "ValidationException", Message: "PartitionKey must be 1..256 chars", StatusCode: 400}
	}
	if len(data)+len(pk) > c.maxRecordBytes {
		return nil, &BridgeError{Code: "ValidationException", Message: "Record exceeds maximum size", StatusCode: 400}
	}
	if ehk != "" {
		if _, _, err := c.ring.Route(pk, ehk); err != nil {
			return nil, err
		}
	}
	if IsKPLAggregated(data) {
		inner, err := DeaggregateKPL(data)
		if err != nil {
			return nil, err
		}
		if c.SchemaMode() == core.BilingualNative {
			out := make([]preparedRec, 0, len(inner))
			for _, rec := range inner {
				if rec.PartitionKey == "" || len(rec.PartitionKey) > 256 {
					return nil, &BridgeError{Code: "ValidationException", Message: "Inner KPL PartitionKey invalid", StatusCode: 400}
				}
				if len(rec.Data)+len(rec.PartitionKey) > c.maxRecordBytes {
					return nil, &BridgeError{Code: "ValidationException", Message: "Inner KPL record exceeds max size", StatusCode: 400}
				}
				recEHK := rec.ExplicitHashKey
				if recEHK == "" {
					recEHK = ehk
				}
				shIdx, shID, err := c.ring.Route(rec.PartitionKey, recEHK)
				if err != nil {
					return nil, err
				}
				out = append(out, preparedRec{shardIdx: shIdx, shardID: shID, pk: rec.PartitionKey, ehk: recEHK, data: rec.Data})
			}
			return out, nil
		}
	}
	shIdx, shID, err := c.ring.Route(pk, ehk)
	if err != nil {
		return nil, err
	}
	return []preparedRec{{shardIdx: shIdx, shardID: shID, pk: pk, ehk: ehk, data: data}}, nil
}

func (c *Client) auditContextAndAttrs(ctx context.Context, op string) (context.Context, map[string]string) {
	headers := c.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "kinesis." + op})
	outCtx := ctx
	if headers.RequestReason != "" {
		outCtx = metadata.AppendToOutgoingContext(ctx, core.MetadataRequestReason, headers.RequestReason)
	}
	return outCtx, headers.PubSubAttributes
}

func (c *Client) topicPath(stream string) string {
	return fmt.Sprintf("projects/%s/topics/kin-%s", c.projectID, sanitizeID(stream))
}

func (c *Client) subscriptionPath(stream, cname string, shIdx int) string {
	return fmt.Sprintf("projects/%s/subscriptions/kin-%s-%s-shard-%012d",
		c.projectID, sanitizeID(stream), sanitizeID(cname), shIdx)
}

func sanitizeID(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-' || ch == '_' || ch == '.' {
			b.WriteByte(ch)
		} else {
			b.WriteByte('-')
		}
	}
	return b.String()
}

func (c *Client) sealIterator(tok iteratorToken) (string, error) {
	raw, err := json.Marshal(tok)
	if err != nil {
		return "", err
	}
	mac := hmac.New(sha256.New, c.iteratorSecret)
	_, _ = mac.Write(raw)
	sig := mac.Sum(nil)
	return base64.RawURLEncoding.EncodeToString(raw) + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

func (c *Client) unsealIterator(token string) (iteratorToken, error) {
	parts := strings.Split(token, ".")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return iteratorToken{}, &BridgeError{Code: "InvalidArgumentException", Message: "Invalid ShardIterator", StatusCode: 400}
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return iteratorToken{}, &BridgeError{Code: "InvalidArgumentException", Message: "Malformed ShardIterator", StatusCode: 400}
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return iteratorToken{}, &BridgeError{Code: "InvalidArgumentException", Message: "Malformed ShardIterator signature", StatusCode: 400}
	}
	mac := hmac.New(sha256.New, c.iteratorSecret)
	_, _ = mac.Write(raw)
	if !hmac.Equal(sig, mac.Sum(nil)) {
		return iteratorToken{}, &BridgeError{Code: "InvalidArgumentException", Message: "Invalid ShardIterator signature", StatusCode: 400}
	}
	var tok iteratorToken
	if err := json.Unmarshal(raw, &tok); err != nil || tok.V != 1 {
		return iteratorToken{}, &BridgeError{Code: "InvalidArgumentException", Message: "Malformed ShardIterator payload", StatusCode: 400}
	}
	if time.Now().UTC().Unix() > tok.Exp {
		return iteratorToken{}, &BridgeError{Code: "ExpiredIteratorException", Message: "ShardIterator expired", StatusCode: 400}
	}
	return tok, nil
}

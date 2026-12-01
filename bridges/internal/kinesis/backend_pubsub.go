package kinesis

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	pubsub "cloud.google.com/go/pubsub/v2/apiv1"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"github.com/google/uuid"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

type pubsubAckBatch struct {
	subPath   string
	ackIDs    []string
	seqs      []string
	expiresAt time.Time
}

// PubSubBackend implements StreamBackend against Cloud Pub/Sub (or PUBSUB_EMULATOR_HOST)
// using ordered topics (kin-<stream>) and shard-filtered subscriptions (kin-<stream>-<consumer>-shard-<idx>).
// It embeds MemoryBackend for metadata & replay fallback while publishing/pulling/seeking/acking
// real Pub/Sub messages and handling ReturnImmediately + DeadlineExceeded cleanly.
type PubSubBackend struct {
	mem        *MemoryBackend
	cfg        Config
	metrics    *KinesisMetrics
	topicAdmin *pubsub.TopicAdminClient
	subAdmin   *pubsub.SubscriptionAdminClient

	ackMu      sync.Mutex
	ackBatches map[string]pubsubAckBatch
}

// NewPubSubBackend initializes gRPC Pub/Sub clients and provisions seeded streams & shard subscriptions.
func NewPubSubBackend(ctx context.Context, cfg Config, metrics *KinesisMetrics) (*PubSubBackend, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	var dialOpts []gcpclient.Option
	if cfg.PubSubEmulatorHost != "" {
		dialOpts = append(dialOpts, gcpclient.WithEnvLookup(func(k string) (string, bool) {
			if k == gcpclient.EnvPubSubEmulator {
				return cfg.PubSubEmulatorHost, true
			}
			return "", false
		}))
	} else {
		creds := gcpclient.NewADCBearerCredentials(gcpclient.ServicePubSub)
		dialOpts = append(dialOpts, gcpclient.WithPerRPCCredentials(creds))
	}

	dc, err := gcpclient.BuildDialConfig(gcpclient.ServicePubSub, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("kinesis: build pubsub dial config: %w", err)
	}

	clientOpts := []option.ClientOption{
		option.WithEndpoint(dc.Endpoint),
	}
	if dc.IsEmulator {
		clientOpts = append(clientOpts, option.WithoutAuthentication())
	}
	for _, dOpt := range dc.GRPCDialOptions {
		clientOpts = append(clientOpts, option.WithGRPCDialOption(dOpt))
	}

	topicAdmin, err := pubsub.NewTopicAdminClient(ctx, clientOpts...)
	if err != nil {
		return nil, fmt.Errorf("kinesis: NewTopicAdminClient: %w", err)
	}
	subAdmin, err := pubsub.NewSubscriptionAdminClient(ctx, clientOpts...)
	if err != nil {
		_ = topicAdmin.Close()
		return nil, fmt.Errorf("kinesis: NewSubscriptionAdminClient: %w", err)
	}

	mem := NewMemoryBackend(cfg, metrics)
	b := &PubSubBackend{
		mem:        mem,
		cfg:        cfg,
		metrics:    metrics,
		topicAdmin: topicAdmin,
		subAdmin:   subAdmin,
		ackBatches: make(map[string]pubsubAckBatch),
	}

	seedCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for _, seed := range cfg.SeedStreams {
		if err := b.ensurePubSubTopology(seedCtx, seed.Name, seed.VirtualShardCount, seed.RetentionHours, seed.EFOConsumers); err != nil {
			slog.Warn("kinesis: pubsub seed topology failed during startup; will lazy-ensure on demand",
				"stream", seed.Name,
				"error", err,
			)
		}
	}
	return b, nil
}

func (b *PubSubBackend) BackendName() string { return "pubsub" }

func (b *PubSubBackend) HealthCheck(ctx context.Context) error {
	return b.cfg.HealthCheck(ctx)
}

func (b *PubSubBackend) Close() error {
	var err1, err2 error
	if b.topicAdmin != nil {
		err1 = b.topicAdmin.Close()
	}
	if b.subAdmin != nil {
		err2 = b.subAdmin.Close()
	}
	if err1 != nil {
		return err1
	}
	return err2
}

func (b *PubSubBackend) fullTopic(streamName string) string {
	return fmt.Sprintf("projects/%s/topics/kin-%s", b.cfg.GCPProjectID, sanitizePubSubID(streamName))
}

func (b *PubSubBackend) fullSub(streamName, consumer string, shardIdx int) string {
	return fmt.Sprintf("projects/%s/subscriptions/kin-%s-%s-shard-%012d",
		b.cfg.GCPProjectID, sanitizePubSubID(streamName), sanitizePubSubID(consumer), shardIdx)
}

func sanitizePubSubID(s string) string {
	var out strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' {
			out.WriteByte(c)
		} else {
			out.WriteByte('-')
		}
	}
	return out.String()
}

func (b *PubSubBackend) withAuditContext(ctx context.Context) context.Context {
	if attr, ok := audit.AttributionFromContext(ctx); ok && attr.RequestReason != "" {
		return audit.AppendGRPCRequestReason(ctx, attr.RequestReason)
	}
	return ctx
}

func (b *PubSubBackend) ensurePubSubTopology(ctx context.Context, stream string, shardCount, retentionHours int, efoConsumers []string) error {
	if shardCount <= 0 {
		shardCount = b.cfg.VirtualShardCount
	}
	if retentionHours <= 0 {
		retentionHours = DefaultRetentionHours
	}
	topicName := b.fullTopic(stream)
	_, err := b.topicAdmin.CreateTopic(b.withAuditContext(ctx), &pubsubpb.Topic{
		Name:                     topicName,
		MessageRetentionDuration: durationpb.New(time.Duration(retentionHours) * time.Hour),
	})
	if err != nil && status.Code(err) != codes.AlreadyExists {
		return err
	}

	consumers := append([]string{"default"}, efoConsumers...)
	for _, cname := range consumers {
		if err := b.ensureConsumerSubs(ctx, stream, topicName, cname, shardCount, retentionHours); err != nil {
			return err
		}
	}
	return nil
}

func (b *PubSubBackend) ensureStreamTopologyFromMem(ctx context.Context, st *memStream) error {
	b.mem.mu.RLock()
	streamName := st.meta.Name
	shardCount := len(st.shards)
	retentionHours := st.meta.RetentionHours
	consumers := make([]string, 0, len(st.meta.Consumers))
	for cname := range st.meta.Consumers {
		consumers = append(consumers, cname)
	}
	b.mem.mu.RUnlock()
	return b.ensurePubSubTopology(ctx, streamName, shardCount, retentionHours, consumers)
}

func (b *PubSubBackend) ensureConsumerSubs(ctx context.Context, stream, topicName, consumer string, shardCount, retentionHours int) error {
	for i := 0; i < shardCount; i++ {
		subName := b.fullSub(stream, consumer, i)
		_, err := b.subAdmin.CreateSubscription(b.withAuditContext(ctx), &pubsubpb.Subscription{
			Name:                     subName,
			Topic:                    topicName,
			AckDeadlineSeconds:       60,
			RetainAckedMessages:      true,
			EnableMessageOrdering:    true,
			MessageRetentionDuration: durationpb.New(time.Duration(retentionHours) * time.Hour),
			Filter:                   fmt.Sprintf(`attributes._kin_shard = %q`, ShardID(i)),
		})
		if err != nil && status.Code(err) != codes.AlreadyExists {
			return err
		}
	}
	return nil
}

func (b *PubSubBackend) StreamExists(ctx context.Context, streamName string) bool {
	if b.mem.StreamExists(ctx, streamName) {
		return true
	}
	_, err := b.topicAdmin.GetTopic(b.withAuditContext(ctx), &pubsubpb.GetTopicRequest{Topic: b.fullTopic(streamName)})
	return err == nil
}

func (b *PubSubBackend) ConsumerExists(ctx context.Context, streamARN, consumerName string) bool {
	return b.mem.ConsumerExists(ctx, streamARN, consumerName)
}

func (b *PubSubBackend) ListStreams(ctx context.Context, req ListStreamsRequest) (ListStreamsResponse, error) {
	return b.mem.ListStreams(ctx, req)
}

func (b *PubSubBackend) DescribeStream(ctx context.Context, req DescribeStreamRequest) (DescribeStreamResponse, error) {
	return b.mem.DescribeStream(ctx, req)
}

func (b *PubSubBackend) DescribeStreamSummary(ctx context.Context, req DescribeStreamSummaryRequest) (DescribeStreamSummaryResponse, error) {
	return b.mem.DescribeStreamSummary(ctx, req)
}

func (b *PubSubBackend) ListShards(ctx context.Context, req ListShardsRequest) (ListShardsResponse, error) {
	return b.mem.ListShards(ctx, req)
}

func (b *PubSubBackend) DescribeLimits(ctx context.Context) (DescribeLimitsResponse, error) {
	return b.mem.DescribeLimits(ctx)
}

func (b *PubSubBackend) CreateStream(ctx context.Context, req CreateStreamRequest) error {
	if err := b.mem.CreateStream(ctx, req); err != nil {
		return err
	}
	sc := req.ShardCount
	if sc <= 0 {
		sc = b.cfg.VirtualShardCount
	}
	return b.ensurePubSubTopology(ctx, req.StreamName, sc, DefaultRetentionHours, nil)
}

func (b *PubSubBackend) DeleteStream(ctx context.Context, req DeleteStreamRequest) error {
	st, err := b.mem.getStream(req.StreamName, req.StreamARN)
	if err != nil {
		return err
	}
	if err := b.mem.DeleteStream(ctx, req); err != nil {
		return err
	}
	_ = b.topicAdmin.DeleteTopic(b.withAuditContext(ctx), &pubsubpb.DeleteTopicRequest{Topic: b.fullTopic(st.meta.Name)})
	return nil
}

func (b *PubSubBackend) UpdateShardCount(ctx context.Context, req UpdateShardCountRequest) (UpdateShardCountResponse, error) {
	return b.mem.UpdateShardCount(ctx, req)
}

func (b *PubSubBackend) IncreaseRetention(ctx context.Context, req RetentionRequest) error {
	return b.mem.IncreaseRetention(ctx, req)
}

func (b *PubSubBackend) DecreaseRetention(ctx context.Context, req RetentionRequest) error {
	return b.mem.DecreaseRetention(ctx, req)
}

func (b *PubSubBackend) ListTagsForStream(ctx context.Context, req ListTagsForStreamRequest) (ListTagsForStreamResponse, error) {
	return b.mem.ListTagsForStream(ctx, req)
}

func (b *PubSubBackend) AddTagsToStream(ctx context.Context, req AddTagsToStreamRequest) error {
	return b.mem.AddTagsToStream(ctx, req)
}

func (b *PubSubBackend) RemoveTagsFromStream(ctx context.Context, req RemoveTagsFromStreamRequest) error {
	return b.mem.RemoveTagsFromStream(ctx, req)
}

func (b *PubSubBackend) RegisterStreamConsumer(ctx context.Context, req RegisterStreamConsumerRequest) (RegisterStreamConsumerResponse, error) {
	resp, err := b.mem.RegisterStreamConsumer(ctx, req)
	if err != nil {
		return resp, err
	}
	streamName, _ := parseStreamNameFromARN(req.StreamARN)
	if st, err2 := b.mem.getStream(streamName, req.StreamARN); err2 == nil {
		b.mem.mu.RLock()
		sName := st.meta.Name
		shardCount := st.meta.Ring.Count
		retentionHours := st.meta.RetentionHours
		b.mem.mu.RUnlock()
		_ = b.ensureConsumerSubs(ctx, sName, b.fullTopic(sName), req.ConsumerName, shardCount, retentionHours)
	}
	return resp, nil
}

func (b *PubSubBackend) DescribeStreamConsumer(ctx context.Context, req DescribeStreamConsumerRequest) (DescribeStreamConsumerResponse, error) {
	return b.mem.DescribeStreamConsumer(ctx, req)
}

func (b *PubSubBackend) ListStreamConsumers(ctx context.Context, req ListStreamConsumersRequest) (ListStreamConsumersResponse, error) {
	return b.mem.ListStreamConsumers(ctx, req)
}

func (b *PubSubBackend) DeregisterStreamConsumer(ctx context.Context, req DeregisterStreamConsumerRequest) error {
	return b.mem.DeregisterStreamConsumer(ctx, req)
}

func lockShardPubs(shards []*memShard, preps []preparedRecord) func() {
	if len(preps) == 0 {
		return func() {}
	}
	seen := make(map[int]struct{}, len(preps))
	idxs := make([]int, 0, len(preps))
	for _, pr := range preps {
		if pr.ShardIdx < 0 || pr.ShardIdx >= len(shards) {
			continue
		}
		if _, ok := seen[pr.ShardIdx]; ok {
			continue
		}
		seen[pr.ShardIdx] = struct{}{}
		idxs = append(idxs, pr.ShardIdx)
	}
	sort.Ints(idxs)
	for _, idx := range idxs {
		shards[idx].pubMu.Lock()
	}
	return func() {
		for i := len(idxs) - 1; i >= 0; i-- {
			shards[idxs[i]].pubMu.Unlock()
		}
	}
}

func (b *PubSubBackend) PutRecord(ctx context.Context, req PutRecordRequest) (PutRecordResponse, error) {
	st, err := b.mem.getStream(req.StreamName, req.StreamARN)
	if err != nil {
		return PutRecordResponse{}, err
	}
	b.mem.mu.RLock()
	streamName := st.meta.Name
	ring := st.meta.Ring
	shards := st.shards[:len(st.shards):len(st.shards)]
	b.mem.mu.RUnlock()

	prepared, err := preparePutEntry(b.cfg, ring, req.PartitionKey, req.ExplicitHashKey, req.Data)
	if err != nil {
		return PutRecordResponse{}, err
	}
	for _, pr := range prepared {
		if pr.ShardIdx < 0 || pr.ShardIdx >= len(shards) {
			return PutRecordResponse{}, notFoundShardErr(streamName, pr.ShardID)
		}
	}

	auditAttrs := auditAttrsFromContext(ctx)
	topicName := b.fullTopic(streamName)
	var firstShard, firstSeq string

	unlock := lockShardPubs(shards, prepared)
	defer unlock()

	for i, pr := range prepared {
		seq, ts := st.seqGen.next(pr.ShardIdx, b.mem.clock())
		attrs := maps.Clone(auditAttrs)
		if attrs == nil {
			attrs = make(map[string]string)
		}
		attrs["_kin_shard"] = pr.ShardID
		attrs["_kin_seq"] = seq
		if pr.ExplicitHashKey != "" {
			attrs["_kin_ehk"] = pr.ExplicitHashKey
		}
		if b.cfg.SchemaMode == codec.SchemaModeStrictEnvelope {
			attrs["_kin_schema_mode"] = string(codec.SchemaModeStrictEnvelope)
		}

		pubReq := &pubsubpb.PublishRequest{
			Topic: topicName,
			Messages: []*pubsubpb.PubsubMessage{
				{
					Data:        pr.Data,
					OrderingKey: pr.PartitionKey,
					Attributes:  attrs,
				},
			},
		}
		_, pubErr := b.topicAdmin.Publish(b.withAuditContext(ctx), pubReq)
		if status.Code(pubErr) == codes.NotFound {
			if ensureErr := b.ensureStreamTopologyFromMem(ctx, st); ensureErr == nil {
				_, pubErr = b.topicAdmin.Publish(b.withAuditContext(ctx), pubReq)
			}
		}
		if pubErr != nil {
			return PutRecordResponse{}, pubErr
		}

		sh := shards[pr.ShardIdx]
		sh.appendRecord(StoredRecord{
			ShardID:         pr.ShardID,
			SequenceNumber:  seq,
			PartitionKey:    pr.PartitionKey,
			ExplicitHashKey: pr.ExplicitHashKey,
			Data:            pr.Data,
			ArrivalTime:     ts,
			Attributes:      attrs,
		})
		if b.metrics != nil {
			b.metrics.RecordsIngested.WithLabelValues(streamName, pr.ShardID, strconv.FormatBool(pr.KPLDeaggregated)).Inc()
		}
		if i == 0 {
			firstShard = pr.ShardID
			firstSeq = seq
		}
	}

	return PutRecordResponse{
		ShardId:        firstShard,
		SequenceNumber: firstSeq,
		EncryptionType: "KMS",
	}, nil
}

func (b *PubSubBackend) PutRecords(ctx context.Context, req PutRecordsRequest) (PutRecordsResponse, error) {
	st, err := b.mem.getStream(req.StreamName, req.StreamARN)
	if err != nil {
		return PutRecordsResponse{}, err
	}
	if len(req.Records) == 0 || len(req.Records) > MaxPutRecordsCount {
		return PutRecordsResponse{}, &errmap.DomainError{
			Kind: errmap.KindInvalidArgument, Code: "ValidationException", HTTPStatus: 400,
			Message: fmt.Sprintf("PutRecords requires 1..%d records (got %d).", MaxPutRecordsCount, len(req.Records)),
		}
	}
	totalBytes := 0
	for _, entry := range req.Records {
		totalBytes += len(entry.Data) + len([]byte(entry.PartitionKey))
	}
	if totalBytes > MaxPutRecordsBatchBytes {
		return PutRecordsResponse{}, &errmap.DomainError{
			Kind: errmap.KindPayloadTooLarge, Code: "InvalidArgumentException", HTTPStatus: 400,
			Message: fmt.Sprintf("PutRecords total batch size (%d bytes) exceeds 5 MiB limit.", totalBytes),
		}
	}

	b.mem.mu.RLock()
	streamName := st.meta.Name
	ring := st.meta.Ring
	shards := st.shards[:len(st.shards):len(st.shards)]
	b.mem.mu.RUnlock()

	preparedPerEntry := make([][]preparedRecord, len(req.Records))
	for i, entry := range req.Records {
		prep, err := preparePutEntry(b.cfg, ring, entry.PartitionKey, entry.ExplicitHashKey, entry.Data)
		if err != nil {
			return PutRecordsResponse{}, err
		}
		for _, pr := range prep {
			if pr.ShardIdx < 0 || pr.ShardIdx >= len(shards) {
				return PutRecordsResponse{}, notFoundShardErr(streamName, pr.ShardID)
			}
		}
		preparedPerEntry[i] = prep
	}

	auditAttrs := auditAttrsFromContext(ctx)
	topicName := b.fullTopic(streamName)
	results := make([]PutRecordsResultEntry, len(req.Records))
	failedCount := 0

	for i, preps := range preparedPerEntry {
		unlock := lockShardPubs(shards, preps)
		msgs := make([]*pubsubpb.PubsubMessage, 0, len(preps))
		seqs := make([]string, 0, len(preps))
		times := make([]time.Time, 0, len(preps))
		attrList := make([]map[string]string, 0, len(preps))

		for _, pr := range preps {
			seq, ts := st.seqGen.next(pr.ShardIdx, b.mem.clock())
			attrs := maps.Clone(auditAttrs)
			if attrs == nil {
				attrs = make(map[string]string)
			}
			attrs["_kin_shard"] = pr.ShardID
			attrs["_kin_seq"] = seq
			if pr.ExplicitHashKey != "" {
				attrs["_kin_ehk"] = pr.ExplicitHashKey
			}
			msgs = append(msgs, &pubsubpb.PubsubMessage{
				Data:        pr.Data,
				OrderingKey: pr.PartitionKey,
				Attributes:  attrs,
			})
			seqs = append(seqs, seq)
			times = append(times, ts)
			attrList = append(attrList, attrs)
		}

		pubReq := &pubsubpb.PublishRequest{
			Topic:    topicName,
			Messages: msgs,
		}
		_, pubErr := b.topicAdmin.Publish(b.withAuditContext(ctx), pubReq)
		if status.Code(pubErr) == codes.NotFound {
			if ensureErr := b.ensureStreamTopologyFromMem(ctx, st); ensureErr == nil {
				_, pubErr = b.topicAdmin.Publish(b.withAuditContext(ctx), pubReq)
			}
		}
		if pubErr != nil {
			unlock()
			failedCount++
			de := errmap.FromError(pubErr)
			errCode := "InternalFailure"
			if de.Kind == errmap.KindThrottled {
				errCode = "ProvisionedThroughputExceededException"
			}
			results[i] = PutRecordsResultEntry{
				ErrorCode:    errCode,
				ErrorMessage: errmap.SanitizeWireMessage(de.Message),
			}
			continue
		}

		for j, pr := range preps {
			sh := shards[pr.ShardIdx]
			sh.appendRecord(StoredRecord{
				ShardID:         pr.ShardID,
				SequenceNumber:  seqs[j],
				PartitionKey:    pr.PartitionKey,
				ExplicitHashKey: pr.ExplicitHashKey,
				Data:            pr.Data,
				ArrivalTime:     times[j],
				Attributes:      attrList[j],
			})
			if b.metrics != nil {
				b.metrics.RecordsIngested.WithLabelValues(streamName, pr.ShardID, strconv.FormatBool(pr.KPLDeaggregated)).Inc()
			}
		}
		unlock()
		results[i] = PutRecordsResultEntry{
			ShardId:        preps[0].ShardID,
			SequenceNumber: seqs[0],
		}
	}

	return PutRecordsResponse{
		FailedRecordCount: failedCount,
		Records:           results,
		EncryptionType:    "KMS",
	}, nil
}

func (b *PubSubBackend) GetShardIterator(ctx context.Context, req GetShardIteratorRequest) (GetShardIteratorResponse, error) {
	resp, err := b.mem.GetShardIterator(ctx, req)
	if err != nil {
		return resp, err
	}
	if shIdx, ok := ParseShardIndex(req.ShardId); ok {
		if st, sErr := b.mem.getStream(req.StreamName, req.StreamARN); sErr == nil {
			b.mem.mu.RLock()
			streamName := st.meta.Name
			retentionHours := st.meta.RetentionHours
			b.mem.mu.RUnlock()
			subPath := b.fullSub(streamName, "default", shIdx)
			var seekTime time.Time
			switch req.ShardIteratorType {
			case IteratorLatest:
				seekTime = b.mem.clock().UTC()
			case IteratorTrimHorizon:
				seekTime = b.mem.clock().UTC().Add(-time.Duration(retentionHours) * time.Hour)
			case IteratorAtTimestamp:
				seekTime = req.Timestamp.Time.UTC()
			case IteratorAtSequenceNumber, IteratorAfterSequenceNumber:
				if _, ms, _, parsed := ParseSequenceNumber(req.StartingSequenceNumber); parsed && ms > 0 {
					seekTime = time.UnixMilli(ms).UTC().Add(-1 * time.Second)
				}
			}
			if !seekTime.IsZero() {
				seekReq := &pubsubpb.SeekRequest{
					Subscription: subPath,
					Target:       &pubsubpb.SeekRequest_Time{Time: timestamppb.New(seekTime)},
				}
				if _, sErr2 := b.subAdmin.Seek(b.withAuditContext(ctx), seekReq); status.Code(sErr2) == codes.NotFound {
					if ensureErr := b.ensureStreamTopologyFromMem(ctx, st); ensureErr == nil {
						_, _ = b.subAdmin.Seek(b.withAuditContext(ctx), seekReq)
					}
				}
			}
		}
	}
	return resp, nil
}

func (b *PubSubBackend) pruneAckBatchesLocked(now time.Time) {
	for k, batch := range b.ackBatches {
		if !batch.expiresAt.IsZero() && now.After(batch.expiresAt) {
			delete(b.ackBatches, k)
		}
	}
	if len(b.ackBatches) > maxShardAckEntries {
		type kv struct {
			k   string
			exp time.Time
		}
		items := make([]kv, 0, len(b.ackBatches))
		for k, v := range b.ackBatches {
			items = append(items, kv{k: k, exp: v.expiresAt})
		}
		sort.Slice(items, func(i, j int) bool { return items[i].exp.Before(items[j].exp) })
		for i := 0; i < len(items)-maxShardAckEntries; i++ {
			delete(b.ackBatches, items[i].k)
		}
	}
}

func (b *PubSubBackend) GetRecords(ctx context.Context, req GetRecordsRequest) (GetRecordsResponse, error) {
	tok, err := UnsealIterator(b.cfg.IteratorHMACKey, req.ShardIterator, b.mem.clock().UTC())
	if err != nil {
		if err == ErrExpiredIterator {
			return GetRecordsResponse{}, &errmap.DomainError{Kind: errmap.KindInvalidArgument, Code: "ExpiredIteratorException", HTTPStatus: 400, Message: err.Error()}
		}
		return GetRecordsResponse{}, &errmap.DomainError{Kind: errmap.KindInvalidArgument, Code: "InvalidArgumentException", HTTPStatus: 400, Message: err.Error()}
	}
	if req.Limit < 0 || req.Limit > 10000 {
		return GetRecordsResponse{}, &errmap.DomainError{Kind: errmap.KindInvalidArgument, Code: "InvalidArgumentException", HTTPStatus: 400, Message: "Limit must be between 1 and 10000."}
	}
	limit := req.Limit
	if limit == 0 {
		limit = 10000
	}

	st, err := b.mem.getStream(tok.StreamName, req.StreamARN)
	if err != nil {
		return GetRecordsResponse{}, err
	}
	shIdx, ok := ParseShardIndex(tok.ShardID)
	if !ok {
		return GetRecordsResponse{}, notFoundShardErr(st.meta.Name, tok.ShardID)
	}
	subPath := b.fullSub(st.meta.Name, tok.ConsumerName, shIdx)

	now := b.mem.clock().UTC()
	// Ack-on-advance: acknowledge any pending Pub/Sub ackIds from the previous GetRecords call.
	if tok.AckBatch != "" {
		b.ackMu.Lock()
		b.pruneAckBatchesLocked(now)
		batch, hasBatch := b.ackBatches[tok.AckBatch]
		delete(b.ackBatches, tok.AckBatch)
		b.ackMu.Unlock()
		if hasBatch && len(batch.ackIDs) > 0 {
			_ = b.subAdmin.Acknowledge(b.withAuditContext(ctx), &pubsubpb.AcknowledgeRequest{
				Subscription: batch.subPath,
				AckIds:       batch.ackIDs,
			})
		}
	}

	pullCtx, cancel := context.WithTimeout(b.withAuditContext(ctx), 3*time.Second)
	defer cancel()

	// Pull with ReturnImmediately: true and handle DeadlineExceeded cleanly so empty polls NEVER 503.
	pullResp, pullErr := b.subAdmin.Pull(pullCtx, &pubsubpb.PullRequest{
		Subscription:      subPath,
		MaxMessages:       int32(limit),
		ReturnImmediately: true,
	})
	if pullErr != nil {
		if status.Code(pullErr) == codes.DeadlineExceeded || errors.Is(pullErr, context.DeadlineExceeded) {
			pullResp = &pubsubpb.PullResponse{}
		} else if status.Code(pullErr) == codes.NotFound {
			// Fall back to in-memory log if subscription was not yet created on emulator.
			return b.mem.GetRecords(ctx, req)
		} else {
			return GetRecordsResponse{}, pullErr
		}
	}

	var (
		wireRecs []WireRecord
		ackIDs   []string
		dropAcks []string
		lastSeq  string
	)
	if pullResp != nil {
		for _, rm := range pullResp.ReceivedMessages {
			msg := rm.GetMessage()
			if msg == nil {
				continue
			}
			seq := msg.Attributes["_kin_seq"]
			ts := time.Now().UTC()
			if msg.PublishTime != nil {
				ts = msg.PublishTime.AsTime().UTC()
			}
			rec := StoredRecord{
				ShardID:        tok.ShardID,
				SequenceNumber: seq,
				PartitionKey:   msg.OrderingKey,
				Data:           msg.Data,
				ArrivalTime:    ts,
			}
			if !matchesIteratorToken(rec, tok) {
				dropAcks = append(dropAcks, rm.AckId)
				continue
			}
			wireRecs = append(wireRecs, WireRecord{
				SequenceNumber:              seq,
				ApproximateArrivalTimestamp: EpochTime{Time: ts},
				Data:                        msg.Data,
				PartitionKey:                msg.OrderingKey,
				EncryptionType:              "KMS",
			})
			ackIDs = append(ackIDs, rm.AckId)
			lastSeq = seq
		}
	}
	if len(dropAcks) > 0 {
		_ = b.subAdmin.Acknowledge(b.withAuditContext(ctx), &pubsubpb.AcknowledgeRequest{
			Subscription: subPath,
			AckIds:       dropAcks,
		})
	}

	if len(wireRecs) == 0 {
		// Check in-memory mirror if Pub/Sub emulator Pull had not yet indexed seeked records.
		memResp, memErr := b.mem.GetRecords(ctx, req)
		if memErr == nil && len(memResp.Records) > 0 {
			return memResp, nil
		}
	}

	nextTok := tok
	nextTok.AckBatch = ""
	nextTok.ExpiresUnix = b.mem.clock().UTC().Add(IteratorTTL).Unix()
	if len(wireRecs) > 0 {
		_ = b.subAdmin.ModifyAckDeadline(b.withAuditContext(ctx), &pubsubpb.ModifyAckDeadlineRequest{
			Subscription:       subPath,
			AckIds:             ackIDs,
			AckDeadlineSeconds: 60,
		})
		batchID := uuid.NewString()
		b.ackMu.Lock()
		b.ackBatches[batchID] = pubsubAckBatch{
			subPath:   subPath,
			ackIDs:    ackIDs,
			expiresAt: now.Add(IteratorTTL),
		}
		b.pruneAckBatchesLocked(now)
		b.ackMu.Unlock()
		nextTok.Type = IteratorAfterSequenceNumber
		nextTok.Seq = lastSeq
		nextTok.AckBatch = batchID
	}

	if wireRecs == nil {
		wireRecs = []WireRecord{}
	}
	if b.metrics != nil && len(wireRecs) > 0 {
		b.metrics.RecordsDelivered.WithLabelValues(st.meta.Name, tok.ShardID, "poll").Add(float64(len(wireRecs)))
	}
	nextIter, err := SealIterator(b.cfg.IteratorHMACKey, nextTok)
	if err != nil {
		return GetRecordsResponse{}, err
	}
	return GetRecordsResponse{
		Records:            wireRecs,
		NextShardIterator:  nextIter,
		MillisBehindLatest: 0,
	}, nil
}

func (b *PubSubBackend) SubscribeToShard(ctx context.Context, req SubscribeToShardRequest, emit func(SubscribeToShardEvent) error) error {
	return b.mem.SubscribeToShard(ctx, req, emit)
}

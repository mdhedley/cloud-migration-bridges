package kinesis

import (
	"context"
	"fmt"
	"maps"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
)

const maxShardAckEntries = 2048

type memPendingBatch struct {
	chainID   string
	seqs      map[string]struct{}
	expiresAt time.Time
}

type chainAckEntry struct {
	seqs      map[string]struct{}
	expiresAt time.Time
}

type memShard struct {
	mu             sync.Mutex
	pubMu          sync.Mutex
	id             string
	idx            int
	records        []StoredRecord
	pendingBatches map[string]memPendingBatch // batchToken -> pending batch
	chainAcked     map[string]chainAckEntry   // chainID -> acked seqs for that iterator chain
	notifyCh       chan struct{}
}

func newMemShard(idx int) *memShard {
	return &memShard{
		id:             ShardID(idx),
		idx:            idx,
		pendingBatches: make(map[string]memPendingBatch),
		chainAcked:     make(map[string]chainAckEntry),
		notifyCh:       make(chan struct{}),
	}
}

func (s *memShard) appendRecord(rec StoredRecord) {
	s.mu.Lock()
	s.records = append(s.records, rec)
	ch := s.notifyCh
	s.notifyCh = make(chan struct{})
	close(ch)
	s.mu.Unlock()
}

func (s *memShard) appendNextRecord(seqGen *sequenceGenerator, now time.Time, build func(seq string, ts time.Time) StoredRecord) StoredRecord {
	s.mu.Lock()
	seq, ts := seqGen.next(s.idx, now)
	rec := build(seq, ts)
	s.records = append(s.records, rec)
	ch := s.notifyCh
	s.notifyCh = make(chan struct{})
	close(ch)
	s.mu.Unlock()
	return rec
}

func (s *memShard) pruneAckStateLocked(now time.Time) {
	for k, batch := range s.pendingBatches {
		if !batch.expiresAt.IsZero() && now.After(batch.expiresAt) {
			delete(s.pendingBatches, k)
		}
	}
	if len(s.pendingBatches) > maxShardAckEntries {
		type kv struct {
			k   string
			exp time.Time
		}
		items := make([]kv, 0, len(s.pendingBatches))
		for k, v := range s.pendingBatches {
			items = append(items, kv{k: k, exp: v.expiresAt})
		}
		sort.Slice(items, func(i, j int) bool { return items[i].exp.Before(items[j].exp) })
		for i := 0; i < len(items)-maxShardAckEntries; i++ {
			delete(s.pendingBatches, items[i].k)
		}
	}
	for k, entry := range s.chainAcked {
		if !entry.expiresAt.IsZero() && now.After(entry.expiresAt) {
			delete(s.chainAcked, k)
		}
	}
	if len(s.chainAcked) > maxShardAckEntries {
		type kv struct {
			k   string
			exp time.Time
		}
		items := make([]kv, 0, len(s.chainAcked))
		for k, v := range s.chainAcked {
			items = append(items, kv{k: k, exp: v.expiresAt})
		}
		sort.Slice(items, func(i, j int) bool { return items[i].exp.Before(items[j].exp) })
		for i := 0; i < len(items)-maxShardAckEntries; i++ {
			delete(s.chainAcked, items[i].k)
		}
	}
}

func (s *memShard) latestSequence() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.records) == 0 {
		return ""
	}
	return s.records[len(s.records)-1].SequenceNumber
}

type memStream struct {
	meta   StreamMeta
	shards []*memShard
	seqGen sequenceGenerator
}

// MemoryBackend implements StreamBackend in-memory when PUBSUB_EMULATOR_HOST is unset.
type MemoryBackend struct {
	cfg     Config
	metrics *KinesisMetrics
	clock   func() time.Time

	mu      sync.RWMutex
	streams map[string]*memStream
}

// NewMemoryBackend initializes an in-memory Kinesis backend with seeded streams.
func NewMemoryBackend(cfg Config, metrics *KinesisMetrics) *MemoryBackend {
	b := &MemoryBackend{
		cfg:     cfg,
		metrics: metrics,
		clock:   time.Now,
		streams: make(map[string]*memStream),
	}
	for _, seed := range cfg.SeedStreams {
		b.seedStream(seed)
	}
	return b
}

func (b *MemoryBackend) seedStream(seed StreamSeed) {
	const maxMemVirtualShards = 1024
	sc := seed.VirtualShardCount
	if sc <= 0 {
		sc = b.cfg.VirtualShardCount
	}
	if sc <= 0 {
		sc = 1
	} else if sc > maxMemVirtualShards {
		sc = maxMemVirtualShards
	}
	ret := seed.RetentionHours
	if ret <= 0 {
		ret = DefaultRetentionHours
	}
	now := b.clock().UTC()
	arn := formatStreamARN(b.cfg.AWSRegion, b.cfg.AWSAccountID, seed.Name)
	ring := NewShardRing(sc)
	shards := make([]*memShard, sc)
	for i := 0; i < sc; i++ {
		shards[i] = newMemShard(i)
	}
	consumers := make(map[string]ConsumerMeta, len(seed.EFOConsumers))
	for _, cname := range seed.EFOConsumers {
		if cname == "" {
			continue
		}
		consumers[cname] = ConsumerMeta{
			StreamName: seed.Name,
			StreamARN:  arn,
			Name:       cname,
			ARN:        formatConsumerARN(arn, cname, now),
			Status:     "ACTIVE",
			CreatedAt:  now,
		}
	}
	b.mu.Lock()
	b.streams[seed.Name] = &memStream{
		meta: StreamMeta{
			Name:           seed.Name,
			ARN:            arn,
			Status:         "ACTIVE",
			RetentionHours: ret,
			StreamMode:     "PROVISIONED",
			CreatedAt:      now,
			Ring:           ring,
			Tags:           make(map[string]string),
			Consumers:      consumers,
		},
		shards: shards,
	}
	b.mu.Unlock()
}

func (b *MemoryBackend) BackendName() string { return "memory" }

func (b *MemoryBackend) HealthCheck(context.Context) error { return nil }

func (b *MemoryBackend) Close() error { return nil }

func (b *MemoryBackend) getStream(name, arn string) (*memStream, error) {
	resolved := resolveStreamName(name, arn)
	if resolved == "" {
		return nil, notFoundStreamErr("<empty>")
	}
	b.mu.RLock()
	st, ok := b.streams[resolved]
	b.mu.RUnlock()
	if !ok {
		return nil, notFoundStreamErr(resolved)
	}
	return st, nil
}

func (b *MemoryBackend) StreamExists(_ context.Context, streamName string) bool {
	if streamName == "" {
		return false
	}
	b.mu.RLock()
	_, ok := b.streams[streamName]
	b.mu.RUnlock()
	return ok
}

func (b *MemoryBackend) ConsumerExists(_ context.Context, streamARN, consumerName string) bool {
	streamName, ok := parseStreamNameFromARN(streamARN)
	if !ok || consumerName == "" {
		return false
	}
	b.mu.RLock()
	st, exists := b.streams[streamName]
	if !exists {
		b.mu.RUnlock()
		return false
	}
	_, cExists := st.meta.Consumers[consumerName]
	b.mu.RUnlock()
	return cExists
}

func (b *MemoryBackend) ListStreams(_ context.Context, req ListStreamsRequest) (ListStreamsResponse, error) {
	b.mu.RLock()
	names := make([]string, 0, len(b.streams))
	for name := range b.streams {
		if req.ExclusiveStartStreamName != "" && name <= req.ExclusiveStartStreamName {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)
	limit := req.Limit
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	hasMore := false
	if len(names) > limit {
		hasMore = true
		names = names[:limit]
	}
	summaries := make([]StreamSummary, 0, len(names))
	for _, name := range names {
		st := b.streams[name]
		summaries = append(summaries, StreamSummary{
			StreamName:              st.meta.Name,
			StreamARN:               st.meta.ARN,
			StreamStatus:            st.meta.Status,
			StreamModeDetails:       StreamModeDetails{StreamMode: st.meta.StreamMode},
			StreamCreationTimestamp: EpochTime{Time: st.meta.CreatedAt},
		})
	}
	b.mu.RUnlock()
	return ListStreamsResponse{
		StreamNames:     names,
		HasMoreStreams:  hasMore,
		StreamSummaries: summaries,
	}, nil
}

func (b *MemoryBackend) DescribeStream(_ context.Context, req DescribeStreamRequest) (DescribeStreamResponse, error) {
	st, err := b.getStream(req.StreamName, req.StreamARN)
	if err != nil {
		return DescribeStreamResponse{}, err
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	allShards := st.meta.Ring.Shards()
	shards := make([]Shard, 0, len(allShards))
	for _, sh := range allShards {
		if req.ExclusiveStartShardId != "" && sh.ShardId <= req.ExclusiveStartShardId {
			continue
		}
		shards = append(shards, sh)
	}
	hasMore := false
	if req.Limit > 0 && len(shards) > req.Limit {
		hasMore = true
		shards = shards[:req.Limit]
	}
	return DescribeStreamResponse{
		StreamDescription: StreamDescription{
			StreamName:              st.meta.Name,
			StreamARN:               st.meta.ARN,
			StreamStatus:            st.meta.Status,
			StreamModeDetails:       StreamModeDetails{StreamMode: st.meta.StreamMode},
			Shards:                  shards,
			HasMoreShards:           hasMore,
			RetentionPeriodHours:    st.meta.RetentionHours,
			StreamCreationTimestamp: EpochTime{Time: st.meta.CreatedAt},
			EnhancedMonitoring:      []any{},
			EncryptionType:          "KMS",
		},
	}, nil
}

func (b *MemoryBackend) DescribeStreamSummary(_ context.Context, req DescribeStreamSummaryRequest) (DescribeStreamSummaryResponse, error) {
	st, err := b.getStream(req.StreamName, req.StreamARN)
	if err != nil {
		return DescribeStreamSummaryResponse{}, err
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	return DescribeStreamSummaryResponse{
		StreamDescriptionSummary: StreamDescriptionSummary{
			StreamName:              st.meta.Name,
			StreamARN:               st.meta.ARN,
			StreamStatus:            st.meta.Status,
			StreamModeDetails:       StreamModeDetails{StreamMode: st.meta.StreamMode},
			RetentionPeriodHours:    st.meta.RetentionHours,
			StreamCreationTimestamp: EpochTime{Time: st.meta.CreatedAt},
			EnhancedMonitoring:      []any{},
			EncryptionType:          "KMS",
			OpenShardCount:          st.meta.Ring.Count,
			ConsumerCount:           len(st.meta.Consumers),
		},
	}, nil
}

func (b *MemoryBackend) ListShards(_ context.Context, req ListShardsRequest) (ListShardsResponse, error) {
	st, err := b.getStream(req.StreamName, req.StreamARN)
	if err != nil {
		return ListShardsResponse{}, err
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	allShards := st.meta.Ring.Shards()
	shards := make([]Shard, 0, len(allShards))
	for _, sh := range allShards {
		if req.ExclusiveStartShardId != "" && sh.ShardId <= req.ExclusiveStartShardId {
			continue
		}
		shards = append(shards, sh)
	}
	if req.MaxResults > 0 && len(shards) > req.MaxResults {
		shards = shards[:req.MaxResults]
	}
	return ListShardsResponse{Shards: shards}, nil
}

func (b *MemoryBackend) DescribeLimits(context.Context) (DescribeLimitsResponse, error) {
	b.mu.RLock()
	openShards := 0
	onDemand := 0
	for _, st := range b.streams {
		openShards += st.meta.Ring.Count
		if st.meta.StreamMode == "ON_DEMAND" {
			onDemand++
		}
	}
	b.mu.RUnlock()
	return DescribeLimitsResponse{
		ShardLimit:               500,
		OpenShardCount:           openShards,
		OnDemandStreamCount:      onDemand,
		OnDemandStreamCountLimit: 50,
	}, nil
}

func (b *MemoryBackend) CreateStream(_ context.Context, req CreateStreamRequest) error {
	name := strings.TrimSpace(req.StreamName)
	if name == "" {
		return &errmap.DomainError{Kind: errmap.KindInvalidArgument, Code: "ValidationException", HTTPStatus: 400, Message: "StreamName is required."}
	}
	b.mu.RLock()
	_, exists := b.streams[name]
	b.mu.RUnlock()
	if exists {
		return nil // idempotent when already provisioned
	}
	sc := req.ShardCount
	if sc <= 0 {
		sc = b.cfg.VirtualShardCount
	}
	mode := "PROVISIONED"
	if req.StreamModeDetails != nil && req.StreamModeDetails.StreamMode != "" {
		mode = req.StreamModeDetails.StreamMode
	}
	b.seedStream(StreamSeed{
		Name:              name,
		VirtualShardCount: sc,
		RetentionHours:    DefaultRetentionHours,
	})
	b.mu.Lock()
	if st, ok := b.streams[name]; ok {
		st.meta.StreamMode = mode
	}
	b.mu.Unlock()
	return nil
}

func (b *MemoryBackend) DeleteStream(_ context.Context, req DeleteStreamRequest) error {
	st, err := b.getStream(req.StreamName, req.StreamARN)
	if err != nil {
		return err
	}
	b.mu.Lock()
	delete(b.streams, st.meta.Name)
	b.mu.Unlock()
	return nil
}

func (b *MemoryBackend) UpdateShardCount(_ context.Context, req UpdateShardCountRequest) (UpdateShardCountResponse, error) {
	st, err := b.getStream(req.StreamName, req.StreamARN)
	if err != nil {
		return UpdateShardCountResponse{}, err
	}
	if req.TargetShardCount < 1 || req.TargetShardCount > MaxVirtualShardCount {
		return UpdateShardCountResponse{}, &errmap.DomainError{
			Kind: errmap.KindInvalidArgument, Code: "InvalidArgumentException", HTTPStatus: 400,
			Message: "TargetShardCount out of range.",
		}
	}
	b.mu.Lock()
	cur := st.meta.Ring.Count
	st.meta.Ring = NewShardRing(req.TargetShardCount)
	for len(st.shards) < req.TargetShardCount {
		st.shards = append(st.shards, newMemShard(len(st.shards)))
	}
	b.mu.Unlock()
	return UpdateShardCountResponse{
		StreamName:        st.meta.Name,
		StreamARN:         st.meta.ARN,
		CurrentShardCount: cur,
		TargetShardCount:  req.TargetShardCount,
	}, nil
}

func (b *MemoryBackend) IncreaseRetention(_ context.Context, req RetentionRequest) error {
	st, err := b.getStream(req.StreamName, req.StreamARN)
	if err != nil {
		return err
	}
	if req.RetentionPeriodHours < DefaultRetentionHours || req.RetentionPeriodHours > MaxRetentionHours {
		return &errmap.DomainError{Kind: errmap.KindInvalidArgument, Code: "InvalidArgumentException", HTTPStatus: 400, Message: "RetentionPeriodHours out of range."}
	}
	b.mu.Lock()
	st.meta.RetentionHours = req.RetentionPeriodHours
	b.mu.Unlock()
	return nil
}

func (b *MemoryBackend) DecreaseRetention(_ context.Context, req RetentionRequest) error {
	return b.IncreaseRetention(context.Background(), req)
}

func (b *MemoryBackend) ListTagsForStream(_ context.Context, req ListTagsForStreamRequest) (ListTagsForStreamResponse, error) {
	st, err := b.getStream(req.StreamName, req.StreamARN)
	if err != nil {
		return ListTagsForStreamResponse{}, err
	}
	b.mu.RLock()
	tags := make([]Tag, 0, len(st.meta.Tags))
	for k, v := range st.meta.Tags {
		if req.ExclusiveStartTagKey != "" && k <= req.ExclusiveStartTagKey {
			continue
		}
		tags = append(tags, Tag{Key: k, Value: v})
	}
	b.mu.RUnlock()
	sort.Slice(tags, func(i, j int) bool { return tags[i].Key < tags[j].Key })
	return ListTagsForStreamResponse{Tags: tags, HasMoreTags: false}, nil
}

func (b *MemoryBackend) AddTagsToStream(_ context.Context, req AddTagsToStreamRequest) error {
	st, err := b.getStream(req.StreamName, req.StreamARN)
	if err != nil {
		return err
	}
	b.mu.Lock()
	for k, v := range req.Tags {
		st.meta.Tags[k] = v
	}
	b.mu.Unlock()
	return nil
}

func (b *MemoryBackend) RemoveTagsFromStream(_ context.Context, req RemoveTagsFromStreamRequest) error {
	st, err := b.getStream(req.StreamName, req.StreamARN)
	if err != nil {
		return err
	}
	b.mu.Lock()
	for _, k := range req.TagKeys {
		delete(st.meta.Tags, k)
	}
	b.mu.Unlock()
	return nil
}

func (b *MemoryBackend) RegisterStreamConsumer(_ context.Context, req RegisterStreamConsumerRequest) (RegisterStreamConsumerResponse, error) {
	st, err := b.getStream("", req.StreamARN)
	if err != nil {
		return RegisterStreamConsumerResponse{}, err
	}
	cname := strings.TrimSpace(req.ConsumerName)
	if cname == "" {
		return RegisterStreamConsumerResponse{}, &errmap.DomainError{Kind: errmap.KindInvalidArgument, Code: "ValidationException", HTTPStatus: 400, Message: "ConsumerName is required."}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if existing, ok := st.meta.Consumers[cname]; ok {
		return RegisterStreamConsumerResponse{
			Consumer: Consumer{
				ConsumerName:              existing.Name,
				ConsumerARN:               existing.ARN,
				ConsumerStatus:            existing.Status,
				ConsumerCreationTimestamp: EpochTime{Time: existing.CreatedAt},
			},
		}, nil
	}
	now := b.clock().UTC()
	cm := ConsumerMeta{
		StreamName: st.meta.Name,
		StreamARN:  st.meta.ARN,
		Name:       cname,
		ARN:        formatConsumerARN(st.meta.ARN, cname, now),
		Status:     "ACTIVE",
		CreatedAt:  now,
	}
	st.meta.Consumers[cname] = cm
	return RegisterStreamConsumerResponse{
		Consumer: Consumer{
			ConsumerName:              cm.Name,
			ConsumerARN:               cm.ARN,
			ConsumerStatus:            cm.Status,
			ConsumerCreationTimestamp: EpochTime{Time: cm.CreatedAt},
		},
	}, nil
}

func (b *MemoryBackend) DescribeStreamConsumer(_ context.Context, req DescribeStreamConsumerRequest) (DescribeStreamConsumerResponse, error) {
	streamARN := strings.TrimSpace(req.StreamARN)
	cname := strings.TrimSpace(req.ConsumerName)
	if req.ConsumerARN != "" {
		sARN, parsedName, ok := parseConsumerARN(req.ConsumerARN)
		if !ok {
			return DescribeStreamConsumerResponse{}, notFoundConsumerErr(req.ConsumerARN)
		}
		streamARN = sARN
		cname = parsedName
	}
	st, err := b.getStream("", streamARN)
	if err != nil {
		return DescribeStreamConsumerResponse{}, err
	}
	b.mu.RLock()
	cm, ok := st.meta.Consumers[cname]
	b.mu.RUnlock()
	if !ok {
		return DescribeStreamConsumerResponse{}, notFoundConsumerErr(cname)
	}
	return DescribeStreamConsumerResponse{
		ConsumerDescription: ConsumerDescription{
			ConsumerName:              cm.Name,
			ConsumerARN:               cm.ARN,
			ConsumerStatus:            cm.Status,
			ConsumerCreationTimestamp: EpochTime{Time: cm.CreatedAt},
			StreamARN:                 cm.StreamARN,
		},
	}, nil
}

func (b *MemoryBackend) ListStreamConsumers(_ context.Context, req ListStreamConsumersRequest) (ListStreamConsumersResponse, error) {
	st, err := b.getStream("", req.StreamARN)
	if err != nil {
		return ListStreamConsumersResponse{}, err
	}
	b.mu.RLock()
	consumers := make([]Consumer, 0, len(st.meta.Consumers))
	for _, cm := range st.meta.Consumers {
		consumers = append(consumers, Consumer{
			ConsumerName:              cm.Name,
			ConsumerARN:               cm.ARN,
			ConsumerStatus:            cm.Status,
			ConsumerCreationTimestamp: EpochTime{Time: cm.CreatedAt},
		})
	}
	b.mu.RUnlock()
	sort.Slice(consumers, func(i, j int) bool { return consumers[i].ConsumerName < consumers[j].ConsumerName })
	if req.MaxResults > 0 && len(consumers) > req.MaxResults {
		consumers = consumers[:req.MaxResults]
	}
	return ListStreamConsumersResponse{Consumers: consumers}, nil
}

func (b *MemoryBackend) DeregisterStreamConsumer(_ context.Context, req DeregisterStreamConsumerRequest) error {
	streamARN := strings.TrimSpace(req.StreamARN)
	cname := strings.TrimSpace(req.ConsumerName)
	if req.ConsumerARN != "" {
		sARN, parsedName, ok := parseConsumerARN(req.ConsumerARN)
		if !ok {
			return notFoundConsumerErr(req.ConsumerARN)
		}
		streamARN = sARN
		cname = parsedName
	}
	st, err := b.getStream("", streamARN)
	if err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := st.meta.Consumers[cname]; !ok {
		return notFoundConsumerErr(cname)
	}
	delete(st.meta.Consumers, cname)
	return nil
}

func (b *MemoryBackend) PutRecord(ctx context.Context, req PutRecordRequest) (PutRecordResponse, error) {
	st, err := b.getStream(req.StreamName, req.StreamARN)
	if err != nil {
		return PutRecordResponse{}, err
	}
	b.mu.RLock()
	streamName := st.meta.Name
	ring := st.meta.Ring
	shards := st.shards[:len(st.shards):len(st.shards)]
	b.mu.RUnlock()

	prepared, err := preparePutEntry(b.cfg, ring, req.PartitionKey, req.ExplicitHashKey, req.Data)
	if err != nil {
		return PutRecordResponse{}, err
	}

	auditAttrs := auditAttrsFromContext(ctx)
	var firstShard, firstSeq string
	for i, pr := range prepared {
		if pr.ShardIdx < 0 || pr.ShardIdx >= len(shards) {
			return PutRecordResponse{}, notFoundShardErr(streamName, pr.ShardID)
		}
		attrs := maps.Clone(auditAttrs)
		if attrs == nil {
			attrs = make(map[string]string)
		}
		attrs["_kin_shard"] = pr.ShardID
		if pr.ExplicitHashKey != "" {
			attrs["_kin_ehk"] = pr.ExplicitHashKey
		}
		sh := shards[pr.ShardIdx]
		rec := sh.appendNextRecord(&st.seqGen, b.clock(), func(seq string, ts time.Time) StoredRecord {
			return StoredRecord{
				ShardID:         pr.ShardID,
				SequenceNumber:  seq,
				PartitionKey:    pr.PartitionKey,
				ExplicitHashKey: pr.ExplicitHashKey,
				Data:            pr.Data,
				ArrivalTime:     ts,
				Attributes:      attrs,
			}
		})
		if b.metrics != nil {
			b.metrics.RecordsIngested.WithLabelValues(streamName, pr.ShardID, strconv.FormatBool(pr.KPLDeaggregated)).Inc()
		}
		if i == 0 {
			firstShard = pr.ShardID
			firstSeq = rec.SequenceNumber
		}
	}
	return PutRecordResponse{
		ShardId:        firstShard,
		SequenceNumber: firstSeq,
		EncryptionType: "KMS",
	}, nil
}

func (b *MemoryBackend) PutRecords(ctx context.Context, req PutRecordsRequest) (PutRecordsResponse, error) {
	st, err := b.getStream(req.StreamName, req.StreamARN)
	if err != nil {
		return PutRecordsResponse{}, err
	}
	if len(req.Records) == 0 || len(req.Records) > MaxPutRecordsCount {
		return PutRecordsResponse{}, &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			Code:       "ValidationException",
			HTTPStatus: 400,
			Message:    fmt.Sprintf("PutRecords requires 1..%d records (got %d).", MaxPutRecordsCount, len(req.Records)),
		}
	}
	totalBytes := 0
	for _, entry := range req.Records {
		totalBytes += len(entry.Data) + len([]byte(entry.PartitionKey))
	}
	if totalBytes > MaxPutRecordsBatchBytes {
		return PutRecordsResponse{}, &errmap.DomainError{
			Kind:       errmap.KindPayloadTooLarge,
			Code:       "InvalidArgumentException",
			HTTPStatus: 400,
			Message:    fmt.Sprintf("PutRecords total batch size (%d bytes) exceeds 5 MiB limit.", totalBytes),
		}
	}

	b.mu.RLock()
	streamName := st.meta.Name
	ring := st.meta.Ring
	shards := st.shards[:len(st.shards):len(st.shards)]
	b.mu.RUnlock()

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
	results := make([]PutRecordsResultEntry, len(req.Records))
	for i, preps := range preparedPerEntry {
		for j, pr := range preps {
			attrs := maps.Clone(auditAttrs)
			if attrs == nil {
				attrs = make(map[string]string)
			}
			attrs["_kin_shard"] = pr.ShardID
			if pr.ExplicitHashKey != "" {
				attrs["_kin_ehk"] = pr.ExplicitHashKey
			}
			sh := shards[pr.ShardIdx]
			rec := sh.appendNextRecord(&st.seqGen, b.clock(), func(seq string, ts time.Time) StoredRecord {
				return StoredRecord{
					ShardID:         pr.ShardID,
					SequenceNumber:  seq,
					PartitionKey:    pr.PartitionKey,
					ExplicitHashKey: pr.ExplicitHashKey,
					Data:            pr.Data,
					ArrivalTime:     ts,
					Attributes:      attrs,
				}
			})
			if b.metrics != nil {
				b.metrics.RecordsIngested.WithLabelValues(streamName, pr.ShardID, strconv.FormatBool(pr.KPLDeaggregated)).Inc()
			}
			if j == 0 {
				results[i] = PutRecordsResultEntry{
					ShardId:        pr.ShardID,
					SequenceNumber: rec.SequenceNumber,
				}
			}
		}
	}

	return PutRecordsResponse{
		FailedRecordCount: 0,
		Records:           results,
		EncryptionType:    "KMS",
	}, nil
}

func (b *MemoryBackend) GetShardIterator(_ context.Context, req GetShardIteratorRequest) (GetShardIteratorResponse, error) {
	st, err := b.getStream(req.StreamName, req.StreamARN)
	if err != nil {
		return GetShardIteratorResponse{}, err
	}
	shIdx, ok := ParseShardIndex(req.ShardId)
	if !ok {
		return GetShardIteratorResponse{}, notFoundShardErr(st.meta.Name, req.ShardId)
	}
	b.mu.RLock()
	if shIdx >= len(st.shards) {
		b.mu.RUnlock()
		return GetShardIteratorResponse{}, notFoundShardErr(st.meta.Name, req.ShardId)
	}
	sh := st.shards[shIdx]
	b.mu.RUnlock()

	pos := StartingPosition{
		Type:           req.ShardIteratorType,
		SequenceNumber: req.StartingSequenceNumber,
		Timestamp:      req.Timestamp,
	}
	if err := validateStartingPosition(pos); err != nil {
		return GetShardIteratorResponse{}, err
	}

	if b.metrics != nil {
		b.metrics.IteratorSeeks.WithLabelValues(st.meta.Name, req.ShardIteratorType).Inc()
	}

	tok := IteratorToken{
		StreamName:   st.meta.Name,
		ShardID:      req.ShardId,
		ConsumerName: "default",
		Type:         req.ShardIteratorType,
		Seq:          strings.TrimSpace(req.StartingSequenceNumber),
		ChainID:      uuid.NewString(),
		ExpiresUnix:  b.clock().UTC().Add(IteratorTTL).Unix(),
	}
	switch req.ShardIteratorType {
	case IteratorLatest:
		tok.Type = IteratorAfterSequenceNumber
		tok.Seq = sh.latestSequence()
	case IteratorAtTimestamp:
		tok.TimestampMs = req.Timestamp.Time.UTC().UnixMilli()
	}

	sealed, err := SealIterator(b.cfg.IteratorHMACKey, tok)
	if err != nil {
		return GetShardIteratorResponse{}, err
	}
	return GetShardIteratorResponse{ShardIterator: sealed}, nil
}

func (b *MemoryBackend) GetRecords(_ context.Context, req GetRecordsRequest) (GetRecordsResponse, error) {
	tok, err := UnsealIterator(b.cfg.IteratorHMACKey, req.ShardIterator, b.clock().UTC())
	if err != nil {
		if err == ErrExpiredIterator {
			return GetRecordsResponse{}, &errmap.DomainError{
				Kind: errmap.KindInvalidArgument, Code: "ExpiredIteratorException", HTTPStatus: 400, Message: err.Error(),
			}
		}
		return GetRecordsResponse{}, &errmap.DomainError{
			Kind: errmap.KindInvalidArgument, Code: "InvalidArgumentException", HTTPStatus: 400, Message: err.Error(),
		}
	}

	if req.Limit < 0 || req.Limit > 10000 {
		return GetRecordsResponse{}, &errmap.DomainError{
			Kind: errmap.KindInvalidArgument, Code: "InvalidArgumentException", HTTPStatus: 400, Message: "Limit must be between 1 and 10000.",
		}
	}
	limit := req.Limit
	if limit == 0 {
		limit = 10000
	}

	st, err := b.getStream(tok.StreamName, req.StreamARN)
	if err != nil {
		return GetRecordsResponse{}, err
	}
	shIdx, ok := ParseShardIndex(tok.ShardID)
	if !ok {
		return GetRecordsResponse{}, notFoundShardErr(st.meta.Name, tok.ShardID)
	}
	b.mu.RLock()
	if shIdx >= len(st.shards) {
		b.mu.RUnlock()
		return GetRecordsResponse{}, notFoundShardErr(st.meta.Name, tok.ShardID)
	}
	sh := st.shards[shIdx]
	b.mu.RUnlock()

	now := b.clock().UTC()
	sh.mu.Lock()
	sh.pruneAckStateLocked(now)

	// Ack-on-advance: acknowledge records from previous batch for this iterator chain only.
	if tok.AckBatch != "" {
		if batch, ok := sh.pendingBatches[tok.AckBatch]; ok {
			delete(sh.pendingBatches, tok.AckBatch)
			if batch.chainID != "" {
				entry, exists := sh.chainAcked[batch.chainID]
				if !exists || entry.seqs == nil {
					entry.seqs = make(map[string]struct{}, len(batch.seqs))
				}
				for seq := range batch.seqs {
					entry.seqs[seq] = struct{}{}
				}
				entry.expiresAt = now.Add(IteratorTTL)
				sh.chainAcked[batch.chainID] = entry
			}
		}
	}

	var chainAckedSeqs map[string]struct{}
	if tok.ChainID != "" {
		if entry, ok := sh.chainAcked[tok.ChainID]; ok {
			chainAckedSeqs = entry.seqs
			entry.expiresAt = now.Add(IteratorTTL)
			sh.chainAcked[tok.ChainID] = entry
		}
	}

	matched := make([]StoredRecord, 0, min(limit, len(sh.records)))
	for _, rec := range sh.records {
		if !matchesIteratorToken(rec, tok) {
			continue
		}
		if chainAckedSeqs != nil {
			if _, acked := chainAckedSeqs[rec.SequenceNumber]; acked {
				continue
			}
		}
		matched = append(matched, rec)
		if len(matched) >= limit {
			break
		}
	}

	var latestArrival time.Time
	if len(sh.records) > 0 {
		latestArrival = sh.records[len(sh.records)-1].ArrivalTime
	}

	nextTok := tok
	nextTok.AckBatch = ""
	nextTok.ExpiresUnix = now.Add(IteratorTTL).Unix()

	wireRecs := make([]WireRecord, 0, len(matched))
	if len(matched) > 0 {
		batchID := uuid.NewString()
		batchSeqs := make(map[string]struct{}, len(matched))
		for _, rec := range matched {
			batchSeqs[rec.SequenceNumber] = struct{}{}
			cp := make([]byte, len(rec.Data))
			copy(cp, rec.Data)
			wireRecs = append(wireRecs, WireRecord{
				SequenceNumber:              rec.SequenceNumber,
				ApproximateArrivalTimestamp: EpochTime{Time: rec.ArrivalTime},
				Data:                        cp,
				PartitionKey:                rec.PartitionKey,
				EncryptionType:              "KMS",
			})
		}
		sh.pendingBatches[batchID] = memPendingBatch{
			chainID:   tok.ChainID,
			seqs:      batchSeqs,
			expiresAt: now.Add(IteratorTTL),
		}
		sh.pruneAckStateLocked(now)
		nextTok.Type = IteratorAfterSequenceNumber
		nextTok.Seq = matched[len(matched)-1].SequenceNumber
		nextTok.AckBatch = batchID
	}
	sh.mu.Unlock()

	var millisBehind int64
	if len(matched) > 0 && !latestArrival.IsZero() {
		diff := latestArrival.Sub(matched[len(matched)-1].ArrivalTime).Milliseconds()
		if diff > 0 {
			millisBehind = diff
		}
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
		MillisBehindLatest: millisBehind,
	}, nil
}

type subscribeReadyKey struct{}

func withSubscribeReady(ctx context.Context, fn func()) context.Context {
	return context.WithValue(ctx, subscribeReadyKey{}, fn)
}

func notifySubscribeReady(ctx context.Context) {
	if fn, ok := ctx.Value(subscribeReadyKey{}).(func()); ok && fn != nil {
		fn()
	}
}

func (b *MemoryBackend) SubscribeToShard(ctx context.Context, req SubscribeToShardRequest, emit func(SubscribeToShardEvent) error) error {
	streamARN, cname, ok := parseConsumerARN(strings.TrimSpace(req.ConsumerARN))
	if !ok {
		return notFoundConsumerErr(req.ConsumerARN)
	}
	st, err := b.getStream("", streamARN)
	if err != nil {
		return err
	}
	b.mu.RLock()
	_, cExists := st.meta.Consumers[cname]
	b.mu.RUnlock()
	if !cExists {
		return notFoundConsumerErr(req.ConsumerARN)
	}
	shIdx, ok := ParseShardIndex(req.ShardId)
	if !ok {
		return notFoundShardErr(st.meta.Name, req.ShardId)
	}
	b.mu.RLock()
	if shIdx >= len(st.shards) {
		b.mu.RUnlock()
		return notFoundShardErr(st.meta.Name, req.ShardId)
	}
	sh := st.shards[shIdx]
	b.mu.RUnlock()

	if err := validateStartingPosition(req.StartingPosition); err != nil {
		return err
	}

	tok := IteratorToken{
		StreamName:   st.meta.Name,
		ShardID:      req.ShardId,
		ConsumerName: cname,
		Type:         req.StartingPosition.Type,
		Seq:          strings.TrimSpace(req.StartingPosition.SequenceNumber),
	}
	if tok.Type == IteratorLatest {
		tok.Type = IteratorAfterSequenceNumber
		tok.Seq = sh.latestSequence()
	} else if tok.Type == IteratorAtTimestamp {
		tok.TimestampMs = req.StartingPosition.Timestamp.Time.UTC().UnixMilli()
	}

	notifySubscribeReady(ctx)

	windowDeadline := b.clock().UTC().Add(EFOMaxWindow)
	keepalive := time.NewTicker(EFOKeepaliveInterval)
	defer keepalive.Stop()

	for {
		sh.mu.Lock()
		matched := make([]StoredRecord, 0)
		for _, rec := range sh.records {
			if matchesIteratorToken(rec, tok) {
				matched = append(matched, rec)
			}
		}
		var latestArrival time.Time
		if len(sh.records) > 0 {
			latestArrival = sh.records[len(sh.records)-1].ArrivalTime
		}
		notifyCh := sh.notifyCh
		sh.mu.Unlock()

		if len(matched) > 0 {
			wireRecs := make([]WireRecord, 0, len(matched))
			for _, rec := range matched {
				cp := make([]byte, len(rec.Data))
				copy(cp, rec.Data)
				wireRecs = append(wireRecs, WireRecord{
					SequenceNumber:              rec.SequenceNumber,
					ApproximateArrivalTimestamp: EpochTime{Time: rec.ArrivalTime},
					Data:                        cp,
					PartitionKey:                rec.PartitionKey,
					EncryptionType:              "KMS",
				})
			}
			contSeq := matched[len(matched)-1].SequenceNumber
			var millisBehind int64
			if !latestArrival.IsZero() {
				if diff := latestArrival.Sub(matched[len(matched)-1].ArrivalTime).Milliseconds(); diff > 0 {
					millisBehind = diff
				}
			}
			if err := emit(SubscribeToShardEvent{
				Records:                    wireRecs,
				ContinuationSequenceNumber: contSeq,
				MillisBehindLatest:         millisBehind,
			}); err != nil {
				return err
			}
			if b.metrics != nil {
				b.metrics.RecordsDelivered.WithLabelValues(st.meta.Name, req.ShardId, "efo").Add(float64(len(wireRecs)))
			}
			tok.Type = IteratorAfterSequenceNumber
			tok.Seq = contSeq
			continue
		}

		if b.clock().UTC().After(windowDeadline) {
			return nil
		}

		select {
		case <-ctx.Done():
			return nil
		case <-notifyCh:
		case <-keepalive.C:
			contSeq := tok.Seq
			if contSeq == "" {
				contSeq = FormatSequenceNumber(shIdx, b.clock().UTC().UnixMilli(), 0)
			}
			if err := emit(SubscribeToShardEvent{
				Records:                    []WireRecord{},
				ContinuationSequenceNumber: contSeq,
				MillisBehindLatest:         0,
			}); err != nil {
				return err
			}
		}
	}
}

func matchesIteratorToken(rec StoredRecord, tok IteratorToken) bool {
	switch tok.Type {
	case IteratorTrimHorizon:
		return true
	case IteratorLatest:
		return false
	case IteratorAtSequenceNumber:
		return rec.SequenceNumber >= tok.Seq
	case IteratorAfterSequenceNumber:
		if tok.Seq == "" {
			return true
		}
		return rec.SequenceNumber > tok.Seq
	case IteratorAtTimestamp:
		return rec.ArrivalTime.UTC().UnixMilli() >= tok.TimestampMs
	default:
		return false
	}
}

func auditAttrsFromContext(ctx context.Context) map[string]string {
	attr, ok := audit.AttributionFromContext(ctx)
	if !ok || len(attr.PubSubAttributes) == 0 {
		return nil
	}
	out := make(map[string]string, len(attr.PubSubAttributes))
	for k, v := range attr.PubSubAttributes {
		out[k] = v
	}
	return out
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

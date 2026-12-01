package kinesis

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
)

// StoredRecord represents a logical Kinesis record stored in a virtual shard.
type StoredRecord struct {
	ShardID         string
	SequenceNumber  string
	PartitionKey    string
	ExplicitHashKey string
	Data            []byte
	ArrivalTime     time.Time
	Attributes      map[string]string
}

// StreamMeta describes a Kinesis stream and its virtual shard ring.
type StreamMeta struct {
	Name           string
	ARN            string
	Status         string
	RetentionHours int
	StreamMode     string
	CreatedAt      time.Time
	Ring           *ShardRing
	Tags           map[string]string
	Consumers      map[string]ConsumerMeta
}

// ConsumerMeta describes a registered Enhanced Fan-Out (EFO) stream consumer.
type ConsumerMeta struct {
	StreamName string
	StreamARN  string
	Name       string
	ARN        string
	Status     string
	CreatedAt  time.Time
}

// StreamBackend abstracts the Memory and Pub/Sub Kinesis drivers.
type StreamBackend interface {
	BackendName() string
	HealthCheck(ctx context.Context) error
	Close() error

	StreamExists(ctx context.Context, streamName string) bool
	ConsumerExists(ctx context.Context, streamARN, consumerName string) bool

	ListStreams(ctx context.Context, req ListStreamsRequest) (ListStreamsResponse, error)
	DescribeStream(ctx context.Context, req DescribeStreamRequest) (DescribeStreamResponse, error)
	DescribeStreamSummary(ctx context.Context, req DescribeStreamSummaryRequest) (DescribeStreamSummaryResponse, error)
	ListShards(ctx context.Context, req ListShardsRequest) (ListShardsResponse, error)
	DescribeLimits(ctx context.Context) (DescribeLimitsResponse, error)

	CreateStream(ctx context.Context, req CreateStreamRequest) error
	DeleteStream(ctx context.Context, req DeleteStreamRequest) error
	UpdateShardCount(ctx context.Context, req UpdateShardCountRequest) (UpdateShardCountResponse, error)
	IncreaseRetention(ctx context.Context, req RetentionRequest) error
	DecreaseRetention(ctx context.Context, req RetentionRequest) error

	ListTagsForStream(ctx context.Context, req ListTagsForStreamRequest) (ListTagsForStreamResponse, error)
	AddTagsToStream(ctx context.Context, req AddTagsToStreamRequest) error
	RemoveTagsFromStream(ctx context.Context, req RemoveTagsFromStreamRequest) error

	RegisterStreamConsumer(ctx context.Context, req RegisterStreamConsumerRequest) (RegisterStreamConsumerResponse, error)
	DescribeStreamConsumer(ctx context.Context, req DescribeStreamConsumerRequest) (DescribeStreamConsumerResponse, error)
	ListStreamConsumers(ctx context.Context, req ListStreamConsumersRequest) (ListStreamConsumersResponse, error)
	DeregisterStreamConsumer(ctx context.Context, req DeregisterStreamConsumerRequest) error

	PutRecord(ctx context.Context, req PutRecordRequest) (PutRecordResponse, error)
	PutRecords(ctx context.Context, req PutRecordsRequest) (PutRecordsResponse, error)

	GetShardIterator(ctx context.Context, req GetShardIteratorRequest) (GetShardIteratorResponse, error)
	GetRecords(ctx context.Context, req GetRecordsRequest) (GetRecordsResponse, error)
	SubscribeToShard(ctx context.Context, req SubscribeToShardRequest, emit func(SubscribeToShardEvent) error) error
}

// KinesisMetrics holds optional Kinesis-specific Prometheus metrics registered
// on telemetry.Metrics.Registry().
type KinesisMetrics struct {
	RecordsIngested   *prometheus.CounterVec
	RecordsDelivered  *prometheus.CounterVec
	IteratorSeeks     *prometheus.CounterVec
	KCLMillisBehind   *prometheus.GaugeVec
	CloudWatchMetrics *prometheus.CounterVec
}

func RegisterKinesisMetrics(reg *prometheus.Registry) *KinesisMetrics {
	if reg == nil {
		return nil
	}
	ingested := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bridge_kinesis_records_ingested_total",
		Help: "Total Kinesis records ingested by stream, shard, and KPL de-aggregation status.",
	}, []string{"stream", "shard", "kpl_deaggregated"})
	delivered := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bridge_kinesis_records_delivered_total",
		Help: "Total Kinesis records delivered by stream, shard, and delivery mode (poll|efo).",
	}, []string{"stream", "shard", "mode"})
	seeks := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bridge_kinesis_iterator_seeks_total",
		Help: "Total Kinesis iterator seeks by stream and iterator type.",
	}, []string{"stream", "type"})
	kclBehind := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "bridge_kinesis_kcl_millis_behind_latest",
		Help: "Bridged KCL MillisBehindLatest metric reported via built-in CloudWatch PutMetricData sink.",
	}, []string{"namespace", "metric"})
	cwTotal := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "bridge_kinesis_cloudwatch_metrics_received_total",
		Help: "Total CloudWatch PutMetricData data points accepted by the built-in KCL sink.",
	}, []string{"protocol"})

	// Ignore AlreadyRegistered if multiple test instances share a registry.
	registerOrIgnore := func(c prometheus.Collector) {
		_ = reg.Register(c)
	}
	registerOrIgnore(ingested)
	registerOrIgnore(delivered)
	registerOrIgnore(seeks)
	registerOrIgnore(kclBehind)
	registerOrIgnore(cwTotal)

	return &KinesisMetrics{
		RecordsIngested:   ingested,
		RecordsDelivered:  delivered,
		IteratorSeeks:     seeks,
		KCLMillisBehind:   kclBehind,
		CloudWatchMetrics: cwTotal,
	}
}

func formatStreamARN(region, account, name string) string {
	return fmt.Sprintf("arn:aws:kinesis:%s:%s:stream/%s", region, account, name)
}

func formatConsumerARN(streamARN, consumerName string, created time.Time) string {
	return fmt.Sprintf("%s/consumer/%s:%d", streamARN, consumerName, created.UTC().Unix())
}

func parseStreamNameFromARN(streamARN string) (string, bool) {
	idx := strings.Index(streamARN, ":stream/")
	if idx < 0 {
		return "", false
	}
	rest := streamARN[idx+len(":stream/"):]
	if slash := strings.IndexByte(rest, '/'); slash >= 0 {
		rest = rest[:slash]
	}
	rest = strings.TrimSpace(rest)
	return rest, rest != ""
}

func parseConsumerARN(consumerARN string) (streamARN, consumerName string, ok bool) {
	idx := strings.Index(consumerARN, "/consumer/")
	if idx <= 0 {
		return "", "", false
	}
	streamARN = consumerARN[:idx]
	rest := consumerARN[idx+len("/consumer/"):]
	if colon := strings.LastIndexByte(rest, ':'); colon > 0 {
		consumerName = rest[:colon]
	} else {
		consumerName = rest
	}
	consumerName = strings.TrimSpace(consumerName)
	return streamARN, consumerName, consumerName != ""
}

func resolveStreamName(streamName, streamARN string) string {
	if s := strings.TrimSpace(streamName); s != "" {
		return s
	}
	if s, ok := parseStreamNameFromARN(strings.TrimSpace(streamARN)); ok {
		return s
	}
	return ""
}

func validatePartitionKeyAndSize(pk string, data []byte, maxRecordBytes int) error {
	if pk == "" {
		return &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			Code:       "ValidationException",
			HTTPStatus: 400,
			Message:    "PartitionKey must be a non-empty string between 1 and 256 characters.",
		}
	}
	if utf8.RuneCountInString(pk) > 256 {
		return &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			Code:       "ValidationException",
			HTTPStatus: 400,
			Message:    "PartitionKey exceeds maximum length of 256 characters.",
		}
	}
	if len(data)+len([]byte(pk)) > maxRecordBytes {
		return &errmap.DomainError{
			Kind:       errmap.KindPayloadTooLarge,
			Code:       "ValidationException",
			HTTPStatus: 400,
			Message:    fmt.Sprintf("Record size (%d bytes) exceeds maximum allowed %d bytes.", len(data)+len([]byte(pk)), maxRecordBytes),
		}
	}
	return nil
}

type preparedRecord struct {
	ShardIdx        int
	ShardID         string
	PartitionKey    string
	ExplicitHashKey string
	Data            []byte
	KPLDeaggregated bool
}

func preparePutEntry(cfg Config, ring *ShardRing, pk, ehk string, data []byte) ([]preparedRecord, error) {
	if err := validatePartitionKeyAndSize(pk, data, cfg.MaxRecordBytes); err != nil {
		return nil, err
	}
	if ehk != "" {
		if _, _, err := ring.Route(pk, ehk); err != nil {
			return nil, &errmap.DomainError{
				Kind:       errmap.KindInvalidArgument,
				Code:       "InvalidArgumentException",
				HTTPStatus: 400,
				Message:    err.Error(),
			}
		}
	}

	if IsKPLAggregated(data) {
		inner, err := DeaggregateKPL(data)
		if err != nil {
			return nil, &errmap.DomainError{
				Kind:       errmap.KindInvalidArgument,
				Code:       "InvalidArgumentException",
				HTTPStatus: 400,
				Message:    err.Error(),
				Cause:      err,
			}
		}
		if cfg.KPLDeaggregate && cfg.SchemaMode != codec.SchemaModeStrictEnvelope {
			out := make([]preparedRecord, 0, len(inner))
			for _, rec := range inner {
				if err := validatePartitionKeyAndSize(rec.PartitionKey, rec.Data, cfg.MaxRecordBytes); err != nil {
					return nil, err
				}
				recEHK := rec.ExplicitHashKey
				if recEHK == "" {
					recEHK = ehk
				}
				shIdx, shID, err := ring.Route(rec.PartitionKey, recEHK)
				if err != nil {
					return nil, &errmap.DomainError{
						Kind:       errmap.KindInvalidArgument,
						Code:       "InvalidArgumentException",
						HTTPStatus: 400,
						Message:    err.Error(),
					}
				}
				out = append(out, preparedRecord{
					ShardIdx:        shIdx,
					ShardID:         shID,
					PartitionKey:    rec.PartitionKey,
					ExplicitHashKey: recEHK,
					Data:            rec.Data,
					KPLDeaggregated: true,
				})
			}
			return out, nil
		}
	}

	shIdx, shID, err := ring.Route(pk, ehk)
	if err != nil {
		return nil, &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			Code:       "InvalidArgumentException",
			HTTPStatus: 400,
			Message:    err.Error(),
		}
	}
	cp := make([]byte, len(data))
	copy(cp, data)
	return []preparedRecord{{
		ShardIdx:        shIdx,
		ShardID:         shID,
		PartitionKey:    pk,
		ExplicitHashKey: ehk,
		Data:            cp,
		KPLDeaggregated: false,
	}}, nil
}

// sequenceGenerator ensures strictly monotonic publish timestamps + sequence counters.
type sequenceGenerator struct {
	mu     sync.Mutex
	lastMs int64
	seq    uint64
}

func (g *sequenceGenerator) next(shardIdx int, now time.Time) (string, time.Time) {
	ms := now.UTC().UnixMilli()
	g.mu.Lock()
	if ms < g.lastMs {
		ms = g.lastMs
	} else {
		g.lastMs = ms
	}
	g.seq++
	n := g.seq
	g.mu.Unlock()
	return FormatSequenceNumber(shardIdx, ms, n), time.UnixMilli(ms).UTC()
}

func validateStartingPosition(pos StartingPosition) error {
	switch pos.Type {
	case IteratorTrimHorizon, IteratorLatest:
		return nil
	case IteratorAtSequenceNumber, IteratorAfterSequenceNumber:
		if !IsValidNumericSequence(strings.TrimSpace(pos.SequenceNumber)) {
			return &errmap.DomainError{
				Kind:       errmap.KindInvalidArgument,
				Code:       "InvalidArgumentException",
				HTTPStatus: 400,
				Message:    fmt.Sprintf("StartingSequenceNumber is required and must be numeric for %s.", pos.Type),
			}
		}
		return nil
	case IteratorAtTimestamp:
		if pos.Timestamp == nil || pos.Timestamp.IsZero() {
			return &errmap.DomainError{
				Kind:       errmap.KindInvalidArgument,
				Code:       "InvalidArgumentException",
				HTTPStatus: 400,
				Message:    "Timestamp is required for AT_TIMESTAMP.",
			}
		}
		return nil
	default:
		return &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			Code:       "InvalidArgumentException",
			HTTPStatus: 400,
			Message:    fmt.Sprintf("Unsupported ShardIteratorType %q.", pos.Type),
		}
	}
}

func notFoundStreamErr(name string) error {
	return &errmap.DomainError{
		Kind:       errmap.KindNotFound,
		Code:       "ResourceNotFoundException",
		HTTPStatus: 400,
		Message:    fmt.Sprintf("Stream %s under account was not found.", name),
	}
}

func notFoundShardErr(stream, shard string) error {
	return &errmap.DomainError{
		Kind:       errmap.KindNotFound,
		Code:       "ResourceNotFoundException",
		HTTPStatus: 400,
		Message:    fmt.Sprintf("Shard %s in stream %s was not found.", shard, stream),
	}
}

func notFoundConsumerErr(consumer string) error {
	return &errmap.DomainError{
		Kind:       errmap.KindNotFound,
		Code:       "ResourceNotFoundException",
		HTTPStatus: 400,
		Message:    fmt.Sprintf("Consumer %s was not found.", consumer),
	}
}

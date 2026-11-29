package kinesis

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/fxamacker/cbor/v2"
)

var (
	epochCBOREncMode cbor.EncMode
	epochCBORDecMode cbor.DecMode
)

func init() {
	var err error
	epochCBOREncMode, err = cbor.EncOptions{
		Time:    cbor.TimeUnixDynamic,
		TimeTag: cbor.EncTagRequired,
	}.EncMode()
	if err != nil {
		panic("kinesis: failed to initialize cbor EncMode: " + err.Error())
	}
	epochCBORDecMode, err = cbor.DecOptions{}.DecMode()
	if err != nil {
		panic("kinesis: failed to initialize cbor DecMode: " + err.Error())
	}
}

// EpochTime serializes as float64 epoch seconds in AWS JSON 1.1 and as CBOR Tag 1
// (rewritten to Tag 1 epoch milliseconds by protocol.CBORModeAWS11) in CBOR 1.1.
type EpochTime struct {
	Time time.Time
}

func (t EpochTime) IsZero() bool {
	return t.Time.IsZero()
}

func (t EpochTime) MarshalJSON() ([]byte, error) {
	if t.Time.IsZero() {
		return []byte("0"), nil
	}
	sec := float64(t.Time.UnixNano()) / 1e9
	return []byte(strconv.FormatFloat(sec, 'f', 3, 64)), nil
}

func (t *EpochTime) UnmarshalJSON(data []byte) error {
	s := string(data)
	if s == "null" || s == "" {
		t.Time = time.Time{}
		return nil
	}
	var f float64
	if err := json.Unmarshal(data, &f); err == nil {
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Errorf("invalid timestamp %q", s)
		}
		sec, frac := math.Modf(f)
		nsec := int64(math.Round(frac * 1e9))
		t.Time = time.Unix(int64(sec), nsec).UTC()
		return nil
	}
	var str string
	if err := json.Unmarshal(data, &str); err == nil {
		if parsed, pErr := time.Parse(time.RFC3339Nano, str); pErr == nil {
			t.Time = parsed.UTC()
			return nil
		}
		if f2, pErr := strconv.ParseFloat(str, 64); pErr == nil {
			sec, frac := math.Modf(f2)
			t.Time = time.Unix(int64(sec), int64(math.Round(frac*1e9))).UTC()
			return nil
		}
	}
	return fmt.Errorf("invalid JSON timestamp %s", s)
}

func (t EpochTime) MarshalCBOR() ([]byte, error) {
	return epochCBOREncMode.Marshal(t.Time.UTC())
}

func (t *EpochTime) UnmarshalCBOR(data []byte) error {
	var tm time.Time
	if err := epochCBORDecMode.Unmarshal(data, &tm); err == nil {
		t.Time = tm.UTC()
		return nil
	}
	var f float64
	if err := epochCBORDecMode.Unmarshal(data, &f); err == nil {
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Errorf("invalid cbor timestamp")
		}
		sec, frac := math.Modf(f)
		t.Time = time.Unix(int64(sec), int64(math.Round(frac*1e9))).UTC()
		return nil
	}
	var i int64
	if err := epochCBORDecMode.Unmarshal(data, &i); err == nil {
		t.Time = time.Unix(i, 0).UTC()
		return nil
	}
	return fmt.Errorf("invalid CBOR timestamp")
}

// --- Request & Response Wire Types ---

type PutRecordRequest struct {
	StreamName                string `json:"StreamName,omitempty" cbor:"StreamName,omitempty"`
	StreamARN                 string `json:"StreamARN,omitempty" cbor:"StreamARN,omitempty"`
	Data                      []byte `json:"Data" cbor:"Data"`
	PartitionKey              string `json:"PartitionKey" cbor:"PartitionKey"`
	ExplicitHashKey           string `json:"ExplicitHashKey,omitempty" cbor:"ExplicitHashKey,omitempty"`
	SequenceNumberForOrdering string `json:"SequenceNumberForOrdering,omitempty" cbor:"SequenceNumberForOrdering,omitempty"`
}

type PutRecordResponse struct {
	ShardId        string `json:"ShardId" cbor:"ShardId"`
	SequenceNumber string `json:"SequenceNumber" cbor:"SequenceNumber"`
	EncryptionType string `json:"EncryptionType,omitempty" cbor:"EncryptionType,omitempty"`
}

type PutRecordsRequestEntry struct {
	Data            []byte `json:"Data" cbor:"Data"`
	PartitionKey    string `json:"PartitionKey" cbor:"PartitionKey"`
	ExplicitHashKey string `json:"ExplicitHashKey,omitempty" cbor:"ExplicitHashKey,omitempty"`
}

type PutRecordsRequest struct {
	StreamName string                   `json:"StreamName,omitempty" cbor:"StreamName,omitempty"`
	StreamARN  string                   `json:"StreamARN,omitempty" cbor:"StreamARN,omitempty"`
	Records    []PutRecordsRequestEntry `json:"Records" cbor:"Records"`
}

type PutRecordsResultEntry struct {
	SequenceNumber string `json:"SequenceNumber,omitempty" cbor:"SequenceNumber,omitempty"`
	ShardId        string `json:"ShardId,omitempty" cbor:"ShardId,omitempty"`
	ErrorCode      string `json:"ErrorCode,omitempty" cbor:"ErrorCode,omitempty"`
	ErrorMessage   string `json:"ErrorMessage,omitempty" cbor:"ErrorMessage,omitempty"`
}

type PutRecordsResponse struct {
	FailedRecordCount int                     `json:"FailedRecordCount" cbor:"FailedRecordCount"`
	Records           []PutRecordsResultEntry `json:"Records" cbor:"Records"`
	EncryptionType    string                  `json:"EncryptionType,omitempty" cbor:"EncryptionType,omitempty"`
}

type GetShardIteratorRequest struct {
	StreamName             string     `json:"StreamName,omitempty" cbor:"StreamName,omitempty"`
	StreamARN              string     `json:"StreamARN,omitempty" cbor:"StreamARN,omitempty"`
	ShardId                string     `json:"ShardId" cbor:"ShardId"`
	ShardIteratorType      string     `json:"ShardIteratorType" cbor:"ShardIteratorType"`
	StartingSequenceNumber string     `json:"StartingSequenceNumber,omitempty" cbor:"StartingSequenceNumber,omitempty"`
	Timestamp              *EpochTime `json:"Timestamp,omitempty" cbor:"Timestamp,omitempty"`
}

type GetShardIteratorResponse struct {
	ShardIterator string `json:"ShardIterator" cbor:"ShardIterator"`
}

type GetRecordsRequest struct {
	ShardIterator string `json:"ShardIterator" cbor:"ShardIterator"`
	StreamARN     string `json:"StreamARN,omitempty" cbor:"StreamARN,omitempty"`
	Limit         int    `json:"Limit,omitempty" cbor:"Limit,omitempty"`
}

type WireRecord struct {
	SequenceNumber              string    `json:"SequenceNumber" cbor:"SequenceNumber"`
	ApproximateArrivalTimestamp EpochTime `json:"ApproximateArrivalTimestamp" cbor:"ApproximateArrivalTimestamp"`
	Data                        []byte    `json:"Data" cbor:"Data"`
	PartitionKey                string    `json:"PartitionKey" cbor:"PartitionKey"`
	EncryptionType              string    `json:"EncryptionType,omitempty" cbor:"EncryptionType,omitempty"`
}

type GetRecordsResponse struct {
	Records            []WireRecord `json:"Records" cbor:"Records"`
	NextShardIterator  string       `json:"NextShardIterator,omitempty" cbor:"NextShardIterator,omitempty"`
	MillisBehindLatest int64        `json:"MillisBehindLatest" cbor:"MillisBehindLatest"`
}

type StartingPosition struct {
	Type           string     `json:"Type" cbor:"Type"`
	SequenceNumber string     `json:"SequenceNumber,omitempty" cbor:"SequenceNumber,omitempty"`
	Timestamp      *EpochTime `json:"Timestamp,omitempty" cbor:"Timestamp,omitempty"`
}

type SubscribeToShardRequest struct {
	ConsumerARN      string           `json:"ConsumerARN" cbor:"ConsumerARN"`
	ShardId          string           `json:"ShardId" cbor:"ShardId"`
	StartingPosition StartingPosition `json:"StartingPosition" cbor:"StartingPosition"`
}

type SubscribeToShardEvent struct {
	Records                    []WireRecord `json:"Records" cbor:"Records"`
	ContinuationSequenceNumber string       `json:"ContinuationSequenceNumber" cbor:"ContinuationSequenceNumber"`
	MillisBehindLatest         int64        `json:"MillisBehindLatest" cbor:"MillisBehindLatest"`
}

type ListStreamsRequest struct {
	Limit                    int    `json:"Limit,omitempty" cbor:"Limit,omitempty"`
	ExclusiveStartStreamName string `json:"ExclusiveStartStreamName,omitempty" cbor:"ExclusiveStartStreamName,omitempty"`
}

type StreamSummary struct {
	StreamName              string            `json:"StreamName" cbor:"StreamName"`
	StreamARN               string            `json:"StreamARN" cbor:"StreamARN"`
	StreamStatus            string            `json:"StreamStatus" cbor:"StreamStatus"`
	StreamModeDetails       StreamModeDetails `json:"StreamModeDetails" cbor:"StreamModeDetails"`
	StreamCreationTimestamp EpochTime         `json:"StreamCreationTimestamp" cbor:"StreamCreationTimestamp"`
}

type ListStreamsResponse struct {
	StreamNames     []string        `json:"StreamNames" cbor:"StreamNames"`
	HasMoreStreams  bool            `json:"HasMoreStreams" cbor:"HasMoreStreams"`
	StreamSummaries []StreamSummary `json:"StreamSummaries,omitempty" cbor:"StreamSummaries,omitempty"`
}

type StreamModeDetails struct {
	StreamMode string `json:"StreamMode" cbor:"StreamMode"`
}

type DescribeStreamRequest struct {
	StreamName            string `json:"StreamName,omitempty" cbor:"StreamName,omitempty"`
	StreamARN             string `json:"StreamARN,omitempty" cbor:"StreamARN,omitempty"`
	Limit                 int    `json:"Limit,omitempty" cbor:"Limit,omitempty"`
	ExclusiveStartShardId string `json:"ExclusiveStartShardId,omitempty" cbor:"ExclusiveStartShardId,omitempty"`
}

type HashKeyRange struct {
	StartingHashKey string `json:"StartingHashKey" cbor:"StartingHashKey"`
	EndingHashKey   string `json:"EndingHashKey" cbor:"EndingHashKey"`
}

type SequenceNumberRange struct {
	StartingSequenceNumber string `json:"StartingSequenceNumber" cbor:"StartingSequenceNumber"`
	EndingSequenceNumber   string `json:"EndingSequenceNumber,omitempty" cbor:"EndingSequenceNumber,omitempty"`
}

type Shard struct {
	ShardId               string              `json:"ShardId" cbor:"ShardId"`
	HashKeyRange          HashKeyRange        `json:"HashKeyRange" cbor:"HashKeyRange"`
	SequenceNumberRange   SequenceNumberRange `json:"SequenceNumberRange" cbor:"SequenceNumberRange"`
	ParentShardId         string              `json:"ParentShardId,omitempty" cbor:"ParentShardId,omitempty"`
	AdjacentParentShardId string              `json:"AdjacentParentShardId,omitempty" cbor:"AdjacentParentShardId,omitempty"`
}

type StreamDescription struct {
	StreamName              string            `json:"StreamName" cbor:"StreamName"`
	StreamARN               string            `json:"StreamARN" cbor:"StreamARN"`
	StreamStatus            string            `json:"StreamStatus" cbor:"StreamStatus"`
	StreamModeDetails       StreamModeDetails `json:"StreamModeDetails" cbor:"StreamModeDetails"`
	Shards                  []Shard           `json:"Shards" cbor:"Shards"`
	HasMoreShards           bool              `json:"HasMoreShards" cbor:"HasMoreShards"`
	RetentionPeriodHours    int               `json:"RetentionPeriodHours" cbor:"RetentionPeriodHours"`
	StreamCreationTimestamp EpochTime         `json:"StreamCreationTimestamp" cbor:"StreamCreationTimestamp"`
	EnhancedMonitoring      []any             `json:"EnhancedMonitoring" cbor:"EnhancedMonitoring"`
	EncryptionType          string            `json:"EncryptionType" cbor:"EncryptionType"`
}

type DescribeStreamResponse struct {
	StreamDescription StreamDescription `json:"StreamDescription" cbor:"StreamDescription"`
}

type DescribeStreamSummaryRequest struct {
	StreamName string `json:"StreamName,omitempty" cbor:"StreamName,omitempty"`
	StreamARN  string `json:"StreamARN,omitempty" cbor:"StreamARN,omitempty"`
}

type StreamDescriptionSummary struct {
	StreamName              string            `json:"StreamName" cbor:"StreamName"`
	StreamARN               string            `json:"StreamARN" cbor:"StreamARN"`
	StreamStatus            string            `json:"StreamStatus" cbor:"StreamStatus"`
	StreamModeDetails       StreamModeDetails `json:"StreamModeDetails" cbor:"StreamModeDetails"`
	RetentionPeriodHours    int               `json:"RetentionPeriodHours" cbor:"RetentionPeriodHours"`
	StreamCreationTimestamp EpochTime         `json:"StreamCreationTimestamp" cbor:"StreamCreationTimestamp"`
	EnhancedMonitoring      []any             `json:"EnhancedMonitoring" cbor:"EnhancedMonitoring"`
	EncryptionType          string            `json:"EncryptionType" cbor:"EncryptionType"`
	OpenShardCount          int               `json:"OpenShardCount" cbor:"OpenShardCount"`
	ConsumerCount           int               `json:"ConsumerCount" cbor:"ConsumerCount"`
}

type DescribeStreamSummaryResponse struct {
	StreamDescriptionSummary StreamDescriptionSummary `json:"StreamDescriptionSummary" cbor:"StreamDescriptionSummary"`
}

type ListShardsRequest struct {
	StreamName              string     `json:"StreamName,omitempty" cbor:"StreamName,omitempty"`
	StreamARN               string     `json:"StreamARN,omitempty" cbor:"StreamARN,omitempty"`
	NextToken               string     `json:"NextToken,omitempty" cbor:"NextToken,omitempty"`
	ExclusiveStartShardId   string     `json:"ExclusiveStartShardId,omitempty" cbor:"ExclusiveStartShardId,omitempty"`
	MaxResults              int        `json:"MaxResults,omitempty" cbor:"MaxResults,omitempty"`
	StreamCreationTimestamp *EpochTime `json:"StreamCreationTimestamp,omitempty" cbor:"StreamCreationTimestamp,omitempty"`
}

type ListShardsResponse struct {
	Shards    []Shard `json:"Shards" cbor:"Shards"`
	NextToken string  `json:"NextToken,omitempty" cbor:"NextToken,omitempty"`
}

type CreateStreamRequest struct {
	StreamName        string             `json:"StreamName" cbor:"StreamName"`
	ShardCount        int                `json:"ShardCount,omitempty" cbor:"ShardCount,omitempty"`
	StreamModeDetails *StreamModeDetails `json:"StreamModeDetails,omitempty" cbor:"StreamModeDetails,omitempty"`
}

type DeleteStreamRequest struct {
	StreamName              string `json:"StreamName,omitempty" cbor:"StreamName,omitempty"`
	StreamARN               string `json:"StreamARN,omitempty" cbor:"StreamARN,omitempty"`
	EnforceConsumerDeletion bool   `json:"EnforceConsumerDeletion,omitempty" cbor:"EnforceConsumerDeletion,omitempty"`
}

type RegisterStreamConsumerRequest struct {
	StreamARN    string `json:"StreamARN" cbor:"StreamARN"`
	ConsumerName string `json:"ConsumerName" cbor:"ConsumerName"`
}

type Consumer struct {
	ConsumerName              string    `json:"ConsumerName" cbor:"ConsumerName"`
	ConsumerARN               string    `json:"ConsumerARN" cbor:"ConsumerARN"`
	ConsumerStatus            string    `json:"ConsumerStatus" cbor:"ConsumerStatus"`
	ConsumerCreationTimestamp EpochTime `json:"ConsumerCreationTimestamp" cbor:"ConsumerCreationTimestamp"`
}

type RegisterStreamConsumerResponse struct {
	Consumer Consumer `json:"Consumer" cbor:"Consumer"`
}

type DescribeStreamConsumerRequest struct {
	StreamARN    string `json:"StreamARN,omitempty" cbor:"StreamARN,omitempty"`
	ConsumerName string `json:"ConsumerName,omitempty" cbor:"ConsumerName,omitempty"`
	ConsumerARN  string `json:"ConsumerARN,omitempty" cbor:"ConsumerARN,omitempty"`
}

type ConsumerDescription struct {
	ConsumerName              string    `json:"ConsumerName" cbor:"ConsumerName"`
	ConsumerARN               string    `json:"ConsumerARN" cbor:"ConsumerARN"`
	ConsumerStatus            string    `json:"ConsumerStatus" cbor:"ConsumerStatus"`
	ConsumerCreationTimestamp EpochTime `json:"ConsumerCreationTimestamp" cbor:"ConsumerCreationTimestamp"`
	StreamARN                 string    `json:"StreamARN" cbor:"StreamARN"`
}

type DescribeStreamConsumerResponse struct {
	ConsumerDescription ConsumerDescription `json:"ConsumerDescription" cbor:"ConsumerDescription"`
}

type DeregisterStreamConsumerRequest struct {
	StreamARN    string `json:"StreamARN,omitempty" cbor:"StreamARN,omitempty"`
	ConsumerName string `json:"ConsumerName,omitempty" cbor:"ConsumerName,omitempty"`
	ConsumerARN  string `json:"ConsumerARN,omitempty" cbor:"ConsumerARN,omitempty"`
}

type ListStreamConsumersRequest struct {
	StreamARN               string     `json:"StreamARN" cbor:"StreamARN"`
	NextToken               string     `json:"NextToken,omitempty" cbor:"NextToken,omitempty"`
	MaxResults              int        `json:"MaxResults,omitempty" cbor:"MaxResults,omitempty"`
	StreamCreationTimestamp *EpochTime `json:"StreamCreationTimestamp,omitempty" cbor:"StreamCreationTimestamp,omitempty"`
}

type ListStreamConsumersResponse struct {
	Consumers []Consumer `json:"Consumers" cbor:"Consumers"`
	NextToken string     `json:"NextToken,omitempty" cbor:"NextToken,omitempty"`
}

type DescribeLimitsRequest struct{}

type DescribeLimitsResponse struct {
	ShardLimit               int `json:"ShardLimit" cbor:"ShardLimit"`
	OpenShardCount           int `json:"OpenShardCount" cbor:"OpenShardCount"`
	OnDemandStreamCount      int `json:"OnDemandStreamCount" cbor:"OnDemandStreamCount"`
	OnDemandStreamCountLimit int `json:"OnDemandStreamCountLimit" cbor:"OnDemandStreamCountLimit"`
}

type Tag struct {
	Key   string `json:"Key" cbor:"Key"`
	Value string `json:"Value,omitempty" cbor:"Value,omitempty"`
}

type ListTagsForStreamRequest struct {
	StreamName           string `json:"StreamName,omitempty" cbor:"StreamName,omitempty"`
	StreamARN            string `json:"StreamARN,omitempty" cbor:"StreamARN,omitempty"`
	ExclusiveStartTagKey string `json:"ExclusiveStartTagKey,omitempty" cbor:"ExclusiveStartTagKey,omitempty"`
	Limit                int    `json:"Limit,omitempty" cbor:"Limit,omitempty"`
}

type ListTagsForStreamResponse struct {
	Tags        []Tag `json:"Tags" cbor:"Tags"`
	HasMoreTags bool  `json:"HasMoreTags" cbor:"HasMoreTags"`
}

type AddTagsToStreamRequest struct {
	StreamName string            `json:"StreamName,omitempty" cbor:"StreamName,omitempty"`
	StreamARN  string            `json:"StreamARN,omitempty" cbor:"StreamARN,omitempty"`
	Tags       map[string]string `json:"Tags" cbor:"Tags"`
}

type RemoveTagsFromStreamRequest struct {
	StreamName string   `json:"StreamName,omitempty" cbor:"StreamName,omitempty"`
	StreamARN  string   `json:"StreamARN,omitempty" cbor:"StreamARN,omitempty"`
	TagKeys    []string `json:"TagKeys" cbor:"TagKeys"`
}

type RetentionRequest struct {
	StreamName           string `json:"StreamName,omitempty" cbor:"StreamName,omitempty"`
	StreamARN            string `json:"StreamARN,omitempty" cbor:"StreamARN,omitempty"`
	RetentionPeriodHours int    `json:"RetentionPeriodHours" cbor:"RetentionPeriodHours"`
}

type UpdateShardCountRequest struct {
	StreamName       string `json:"StreamName,omitempty" cbor:"StreamName,omitempty"`
	StreamARN        string `json:"StreamARN,omitempty" cbor:"StreamARN,omitempty"`
	TargetShardCount int    `json:"TargetShardCount" cbor:"TargetShardCount"`
	ScalingType      string `json:"ScalingType,omitempty" cbor:"ScalingType,omitempty"`
}

type UpdateShardCountResponse struct {
	StreamName        string `json:"StreamName" cbor:"StreamName"`
	CurrentShardCount int    `json:"CurrentShardCount" cbor:"CurrentShardCount"`
	TargetShardCount  int    `json:"TargetShardCount" cbor:"TargetShardCount"`
	StreamARN         string `json:"StreamARN,omitempty" cbor:"StreamARN,omitempty"`
}

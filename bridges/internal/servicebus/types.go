package servicebus

import (
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
)

// BrokerProperties models Azure Service Bus BrokerProperties header/metadata.
type BrokerProperties struct {
	MessageId                  string     `json:"MessageId,omitempty"`
	CorrelationId              string     `json:"CorrelationId,omitempty"`
	SessionId                  string     `json:"SessionId,omitempty"`
	ReplyToSessionId           string     `json:"ReplyToSessionId,omitempty"`
	PartitionKey               string     `json:"PartitionKey,omitempty"`
	ViaPartitionKey            string     `json:"ViaPartitionKey,omitempty"`
	ReplyTo                    string     `json:"ReplyTo,omitempty"`
	To                         string     `json:"To,omitempty"`
	Label                      string     `json:"Label,omitempty"`
	Subject                    string     `json:"Subject,omitempty"`
	ContentType                string     `json:"ContentType,omitempty"`
	TimeToLive                 float64    `json:"TimeToLive,omitempty"`
	ScheduledEnqueueTimeUtc    string     `json:"ScheduledEnqueueTimeUtc,omitempty"`
	SequenceNumber             int64      `json:"SequenceNumber,omitempty"`
	LockToken                  string     `json:"LockToken,omitempty"`
	LockedUntilUtc             string     `json:"LockedUntilUtc,omitempty"`
	EnqueuedTimeUtc            string     `json:"EnqueuedTimeUtc,omitempty"`
	DeliveryCount              int        `json:"DeliveryCount,omitempty"`
	State                      string     `json:"State,omitempty"`
	DeadLetterReason           string     `json:"DeadLetterReason,omitempty"`
	DeadLetterErrorDescription string     `json:"DeadLetterErrorDescription,omitempty"`
	EnqueuedSequenceNumber     int64      `json:"EnqueuedSequenceNumber,omitempty"`
	LockedUntil                *time.Time `json:"-"`
}

// Message models a pulled/buffered Service Bus message across REST and AMQP.
type Message struct {
	MessageID       string
	Body            []byte
	ContentType     string
	Properties      BrokerProperties
	AppProperties   map[string]any
	Attributes      map[string]string
	AckID           string
	SubPath         string
	SequenceNumber  int64
	DeliveryCount   int
	EnqueuedTimeUtc time.Time
	OrderingKey     string
}

// RuleFilterType identifies a Service Bus subscription rule filter kind.
type RuleFilterType string

const (
	RuleFilterTrue        RuleFilterType = "TrueFilter"
	RuleFilterFalse       RuleFilterType = "FalseFilter"
	RuleFilterSql         RuleFilterType = "SqlFilter"
	RuleFilterCorrelation RuleFilterType = "CorrelationFilter"
)

// CorrelationFilter models an Azure Service Bus CorrelationFilter.
type CorrelationFilter struct {
	CorrelationId    string         `json:"correlationId,omitempty"`
	MessageId        string         `json:"messageId,omitempty"`
	To               string         `json:"to,omitempty"`
	ReplyTo          string         `json:"replyTo,omitempty"`
	Subject          string         `json:"subject,omitempty"`
	SessionId        string         `json:"sessionId,omitempty"`
	ReplyToSessionId string         `json:"replyToSessionId,omitempty"`
	ContentType      string         `json:"contentType,omitempty"`
	Properties       map[string]any `json:"properties,omitempty"`
}

// RuleMeta describes a subscription filter rule.
type RuleMeta struct {
	Name        string             `json:"name"`
	FilterType  RuleFilterType     `json:"filterType"`
	SqlFilter   string             `json:"sqlExpression,omitempty"`
	Correlation *CorrelationFilter `json:"correlationFilter,omitempty"`
	Action      string             `json:"action,omitempty"`
}

// QueueMeta holds provisioned Service Bus queue metadata.
type QueueMeta struct {
	Name                       string
	PubSubTopic                string
	PubSubSub                  string
	DLQTopic                   string
	DLQSub                     string
	RequiresSession            bool
	LockDuration               time.Duration
	MaxDeliveryCount           int
	DefaultMessageTTL          time.Duration
	RequiresDuplicateDetection bool
	DuplicateDetectionWindow   time.Duration
	CreatedAt                  time.Time
}

// TopicMeta holds provisioned Service Bus topic metadata.
type TopicMeta struct {
	Name        string
	PubSubTopic string
	DefaultTTL  time.Duration
	CreatedAt   time.Time
}

// SubscriptionMeta holds provisioned Service Bus topic subscription metadata.
type SubscriptionMeta struct {
	TopicName        string
	Name             string
	PubSubSub        string
	DLQTopic         string
	DLQSub           string
	RequiresSession  bool
	LockDuration     time.Duration
	MaxDeliveryCount int
	Rules            []RuleMeta
	PubSubFilter     string
	CreatedAt        time.Time
}

// StorageQueueMeta holds provisioned Azure Storage Queue metadata.
type StorageQueueMeta struct {
	Account           string
	Name              string
	PubSubTopic       string
	PubSubSub         string
	MessageTTL        time.Duration
	VisibilityTimeout time.Duration
	Metadata          map[string]string
	CreatedAt         time.Time
}

// StorageQueueMessage represents a pulled or posted Azure Storage Queue message.
type StorageQueueMessage struct {
	MessageID       string
	InsertionTime   time.Time
	ExpirationTime  time.Time
	PopReceipt      string
	TimeNextVisible time.Time
	DequeueCount    int
	MessageText     string
	AckID           string
}

func formatRFC1123UTC(t time.Time) string {
	return t.UTC().Format("Mon, 02 Jan 2006 15:04:05 GMT")
}

func isStrictEnvelope(mode codec.SchemaMode) bool {
	return mode == codec.SchemaModeStrictEnvelope
}

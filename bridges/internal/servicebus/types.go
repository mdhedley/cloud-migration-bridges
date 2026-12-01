package servicebus

import (
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/sbcore"
)

// BrokerProperties models Azure Service Bus BrokerProperties header/metadata.
type BrokerProperties = sbcore.BrokerProperties

// Message models a pulled/buffered Service Bus message across REST and AMQP.
type Message = sbcore.Message

// RuleFilterType identifies a Service Bus subscription rule filter kind.
type RuleFilterType = sbcore.RuleFilterType

const (
	RuleFilterTrue        = sbcore.RuleFilterTrue
	RuleFilterFalse       = sbcore.RuleFilterFalse
	RuleFilterSql         = sbcore.RuleFilterSql
	RuleFilterCorrelation = sbcore.RuleFilterCorrelation
)

// CorrelationFilter models an Azure Service Bus CorrelationFilter.
type CorrelationFilter = sbcore.CorrelationFilter

// RuleMeta describes a subscription filter rule.
type RuleMeta = sbcore.RuleMeta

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
	return sbcore.FormatRFC1123UTC(t)
}

func isStrictEnvelope(mode codec.SchemaMode) bool {
	return sbcore.IsStrictEnvelope(coretypes.SchemaMode(mode))
}

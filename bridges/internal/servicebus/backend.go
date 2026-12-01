package servicebus

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
)

var (
	ErrEntityNotFound       = errors.New("servicebus: messaging entity not found")
	ErrSessionLocked        = errors.New("servicebus: session cannot be locked")
	ErrScheduledNotFound    = errors.New("servicebus: scheduled message not found")
	ErrDeferredNotFound     = errors.New("servicebus: deferred message not found")
	ErrStorageQueueNotFound = errors.New("servicebus: storage queue not found")
)

// PulledMessage is a single message pulled from a subscription or DLQ.
type PulledMessage struct {
	AckID           string
	SubName         string
	DeliveryAttempt int
	Message         Message
}

// SessionLockInfo describes an exclusive Service Bus session lock.
type SessionLockInfo struct {
	Entity      string
	SessionID   string
	Owner       string
	LockedUntil time.Time
}

// SubTarget describes a parsed Service Bus entity address.
type SubTarget struct {
	Entity       string // e.g., "orders" or "order-events/Subscriptions/all"
	QueueOrTopic string // e.g., "orders" or "order-events"
	Subscription string // non-empty for topic subscriptions
	IsTopic      bool
	IsDLQ        bool
	IsRulesList  bool   // true for <topic>/Subscriptions/<sub>/Rules
	RuleName     string // non-empty for <topic>/Subscriptions/<sub>/Rules/<ruleName>
	TopicShort   string // Pub/Sub topic short name
	SubShort     string // Pub/Sub subscription short name
	DLQTopic     string // Pub/Sub DLQ topic short name
	DLQSub       string // Pub/Sub DLQ subscription short name
}

// ParseEntityTarget resolves Service Bus entity paths (queues, topics, subscriptions, $DeadLetterQueue).
func ParseEntityTarget(raw string) SubTarget {
	clean := strings.TrimSpace(raw)
	if idx := strings.Index(clean, "://"); idx > 0 {
		scheme := strings.ToLower(clean[:idx])
		if scheme == "amqps" || scheme == "amqp" || scheme == "sb" || scheme == "https" || scheme == "http" {
			if u, err := url.Parse(clean); err == nil {
				clean = u.Path
			} else {
				rest := clean[idx+3:]
				if slash := strings.IndexByte(rest, '/'); slash >= 0 {
					clean = rest[slash:]
				} else {
					clean = ""
				}
			}
		}
	}
	clean = strings.Trim(clean, "/")
	isDLQ := false
	lower := strings.ToLower(clean)
	if strings.HasSuffix(lower, "/$deadletterqueue") {
		isDLQ = true
		clean = strings.TrimSuffix(clean[:len(clean)-len("/$deadletterqueue")], "/")
	} else if strings.HasSuffix(lower, "/$deadletterqueue/") {
		isDLQ = true
		clean = strings.TrimSuffix(clean[:len(clean)-len("/$deadletterqueue/")], "/")
	}

	parts := strings.Split(clean, "/")
	if len(parts) >= 3 && strings.EqualFold(parts[1], "subscriptions") {
		topic := parts[0]
		sub := parts[2]
		var isRulesList bool
		var ruleName string
		if len(parts) == 4 && strings.EqualFold(parts[3], "rules") {
			isRulesList = true
		} else if len(parts) >= 5 && strings.EqualFold(parts[3], "rules") {
			ruleName = parts[4]
		}
		tShort := "sb-" + sanitizePubSubID(topic)
		sShort := tShort + "-sub-" + sanitizePubSubID(sub)
		dlqTopic := sShort + "-dlq"
		dlqSub := dlqTopic + "-sub"
		activeSub := sShort
		if isDLQ {
			activeSub = dlqSub
		}
		entity := topic + "/Subscriptions/" + sub
		if ruleName != "" {
			entity += "/Rules/" + ruleName
		} else if isRulesList {
			entity += "/Rules"
		}
		return SubTarget{
			Entity:       entity,
			QueueOrTopic: topic,
			Subscription: sub,
			IsTopic:      true,
			IsDLQ:        isDLQ,
			IsRulesList:  isRulesList,
			RuleName:     ruleName,
			TopicShort:   tShort,
			SubShort:     activeSub,
			DLQTopic:     dlqTopic,
			DLQSub:       dlqSub,
		}
	}

	q := clean
	if len(parts) > 0 {
		q = parts[0]
	}
	tShort := "sb-" + sanitizePubSubID(q)
	sShort := tShort + "-sub"
	dlqTopic := tShort + "-dlq"
	dlqSub := dlqTopic + "-sub"
	activeSub := sShort
	if isDLQ {
		activeSub = dlqSub
	}
	return SubTarget{
		Entity:       q,
		QueueOrTopic: q,
		IsDLQ:        isDLQ,
		TopicShort:   tShort,
		SubShort:     activeSub,
		DLQTopic:     dlqTopic,
		DLQSub:       dlqSub,
	}
}

func sanitizePubSubID(s string) string {
	r := strings.NewReplacer(".", "-", "/", "-", "$", "-", " ", "-")
	return r.Replace(strings.ToLower(strings.TrimSpace(s)))
}

// ServiceBusBackend defines the backing Pub/Sub + Firestore + Cloud Tasks driver.
type ServiceBusBackend interface {
	BackendName() string
	HealthCheck(ctx context.Context) error
	Close() error

	// Service Bus DDL & discovery
	EnsureQueue(ctx context.Context, seed QueueSeed) (QueueMeta, error)
	GetQueue(ctx context.Context, name string) (QueueMeta, bool)
	QueueExists(ctx context.Context, name string) bool
	ListQueues(ctx context.Context) []QueueMeta
	DeleteQueue(ctx context.Context, name string) error

	EnsureTopic(ctx context.Context, seed TopicSeed) (TopicMeta, error)
	GetTopic(ctx context.Context, name string) (TopicMeta, bool)
	TopicExists(ctx context.Context, name string) bool
	ListTopics(ctx context.Context) []TopicMeta
	DeleteTopic(ctx context.Context, name string) error

	EnsureSubscription(ctx context.Context, topicName string, seed SubscriptionSeed) (SubscriptionMeta, error)
	GetSubscription(ctx context.Context, topicName, subName string) (SubscriptionMeta, bool)
	SubscriptionExists(ctx context.Context, topicName, subName string) bool
	ListSubscriptions(ctx context.Context, topicName string) []SubscriptionMeta
	DeleteSubscription(ctx context.Context, topicName, subName string) error

	GetRules(ctx context.Context, topicName, subName string) ([]RuleMeta, error)
	AddRule(ctx context.Context, topicName, subName string, rule RuleMeta) error
	RemoveRule(ctx context.Context, topicName, subName, ruleName string) error

	// Azure Queue Storage DDL
	EnsureStorageQueue(ctx context.Context, account string, seed StorageQueueSeed) (StorageQueueMeta, error)
	GetStorageQueue(ctx context.Context, account, name string) (StorageQueueMeta, bool)
	StorageQueueExists(ctx context.Context, account, name string) bool
	SetStorageQueueMetadata(ctx context.Context, account, name string, meta map[string]string) error
	ListStorageQueues(ctx context.Context, account string) []StorageQueueMeta
	DeleteStorageQueue(ctx context.Context, account, name string) error
	ApproxStorageQueueCount(ctx context.Context, account, name string) int

	// Messaging data plane
	Publish(ctx context.Context, entity string, msg Message) (int64, error)
	PublishBatch(ctx context.Context, entity string, msgs []Message) ([]int64, error)
	Pull(ctx context.Context, target SubTarget, maxMessages int, sessionID string, wait time.Duration) ([]PulledMessage, error)
	Acknowledge(ctx context.Context, subShort string, ackIDs ...string) error
	ModifyAckDeadline(ctx context.Context, subShort, ackID string, deadline time.Duration) error
	DeadLetter(ctx context.Context, target SubTarget, ackID string, msg Message, reason, desc string) error
	Seek(ctx context.Context, subShort string, t time.Time) error
	UpdateStorageQueueMessage(ctx context.Context, account, queueName, subShort, ackID, newText string, hasBody, textChanged bool, deadline time.Duration) error

	// Scheduled messages
	ScheduleMessage(ctx context.Context, entity string, msg Message, enqueueAt time.Time) (int64, error)
	CancelScheduledMessage(ctx context.Context, entity string, seq int64) error

	// Deferred messages & Peek
	DeferMessage(ctx context.Context, target SubTarget, ackID string, msg Message) error
	ReceiveDeferred(ctx context.Context, target SubTarget, seqs []int64) ([]Message, error)
	PeekMessages(ctx context.Context, target SubTarget, fromSeq int64, count int) ([]Message, error)

	// Sessions
	AcquireSessionLock(ctx context.Context, entity, sessionID, owner string, ttl time.Duration) (SessionLockInfo, error)
	RenewSessionLock(ctx context.Context, entity, sessionID, owner string, ttl time.Duration) (SessionLockInfo, error)
	ReleaseSessionLock(ctx context.Context, entity, sessionID, owner string) error
	GetSessionState(ctx context.Context, entity, sessionID string) ([]byte, error)
	SetSessionState(ctx context.Context, entity, sessionID string, state []byte) error
}

func entityNotFoundErr(entity string) error {
	return &errmap.DomainError{
		Kind:       errmap.KindNotFound,
		HTTPStatus: 404,
		Code:       "com.microsoft:MessagingEntityNotFoundError",
		Message:    fmt.Sprintf("The messaging entity %q could not be found.", entity),
		Cause:      ErrEntityNotFound,
	}
}

func sessionCannotBeLockedErr(entity, sid string) error {
	return &errmap.DomainError{
		Kind:       errmap.KindSessionCannotBeLocked,
		HTTPStatus: 409,
		Code:       "com.microsoft:SessionCannotBeLockedError",
		Message:    fmt.Sprintf("Session %q on %q is already locked by another consumer.", sid, entity),
		Cause:      ErrSessionLocked,
	}
}

func storageQueueNotFoundErr(name string) error {
	return &errmap.DomainError{
		Kind:       errmap.KindContainerNotFound,
		HTTPStatus: 404,
		Code:       "QueueNotFound",
		Message:    fmt.Sprintf("The specified queue %q does not exist.", name),
		Cause:      ErrStorageQueueNotFound,
	}
}

// encodeMessageToPubSub converts a Service Bus Message into Pub/Sub Data, Attributes, and OrderingKey
// honoring BILINGUAL_NATIVE vs STRICT_ENVELOPE.
func encodeMessageToPubSub(msg Message, mode codec.SchemaMode) ([]byte, map[string]string, string) {
	attrs := make(map[string]string, len(msg.Attributes)+12)
	for k, v := range msg.Attributes {
		attrs[k] = v
	}
	for k, v := range msg.AppProperties {
		switch tv := v.(type) {
		case string:
			attrs[k] = tv
		case bool:
			attrs[k] = strconv.FormatBool(tv)
			attrs["_t."+k] = "bool"
		case int, int32, int64:
			attrs[k] = fmt.Sprint(tv)
			attrs["_t."+k] = "int64"
		case float32, float64:
			attrs[k] = fmt.Sprint(tv)
			attrs["_t."+k] = "double"
		default:
			attrs[k] = fmt.Sprint(tv)
		}
	}
	if msg.MessageID != "" {
		attrs["ce-id"] = msg.MessageID
		attrs["_sb_id"] = msg.MessageID
	} else if msg.Properties.MessageId != "" {
		attrs["ce-id"] = msg.Properties.MessageId
		attrs["_sb_id"] = msg.Properties.MessageId
	}
	if subj := msg.Properties.Label; subj != "" {
		attrs["ce-subject"] = subj
		attrs["_sb_subject"] = subj
	} else if msg.Properties.Subject != "" {
		attrs["ce-subject"] = msg.Properties.Subject
		attrs["_sb_subject"] = msg.Properties.Subject
	}
	if ct := msg.ContentType; ct != "" {
		attrs["content-type"] = ct
	} else if msg.Properties.ContentType != "" {
		attrs["content-type"] = msg.Properties.ContentType
	}
	if msg.Properties.CorrelationId != "" {
		attrs["correlation-id"] = msg.Properties.CorrelationId
	}
	if msg.Properties.ReplyTo != "" {
		attrs["_sb_reply_to"] = msg.Properties.ReplyTo
	}
	if msg.Properties.To != "" {
		attrs["_sb_to"] = msg.Properties.To
	}
	if msg.Properties.SessionId != "" {
		attrs["_sb_session_id"] = msg.Properties.SessionId
	}
	if msg.Properties.ReplyToSessionId != "" {
		attrs["_sb_reply_to_session_id"] = msg.Properties.ReplyToSessionId
	}
	if msg.Properties.DeadLetterReason != "" {
		attrs["DeadLetterReason"] = msg.Properties.DeadLetterReason
	}
	if msg.Properties.DeadLetterErrorDescription != "" {
		attrs["DeadLetterErrorDescription"] = msg.Properties.DeadLetterErrorDescription
	}
	if msg.SequenceNumber > 0 {
		attrs["_sb_seq"] = strconv.FormatInt(msg.SequenceNumber, 10)
	}

	orderingKey := msg.OrderingKey
	if orderingKey == "" {
		if msg.Properties.SessionId != "" {
			orderingKey = msg.Properties.SessionId
		} else if msg.Properties.PartitionKey != "" {
			orderingKey = msg.Properties.PartitionKey
		}
	}

	data := msg.Body
	if isStrictEnvelope(mode) {
		env := map[string]any{
			"body_b64":   base64.StdEncoding.EncodeToString(msg.Body),
			"properties": msg.Properties,
			"app_props":  msg.AppProperties,
		}
		if raw, err := json.Marshal(env); err == nil {
			data = raw
			attrs["_bridge_envelope"] = "strict"
		}
	}
	return data, attrs, orderingKey
}

func decodePubSubToMessage(data []byte, attrs map[string]string, psMsgID string, pubTime time.Time, deliveryAttempt int, seq int64, orderingKey string) Message {
	body := append([]byte(nil), data...)
	appProps := make(map[string]any)
	props := BrokerProperties{
		DeliveryCount: deliveryAttempt,
	}

	if attrs["_bridge_envelope"] == "strict" {
		var env struct {
			BodyB64    string           `json:"body_b64"`
			Properties BrokerProperties `json:"properties"`
			AppProps   map[string]any   `json:"app_props"`
		}
		if json.Unmarshal(data, &env) == nil {
			if dec, err := base64.StdEncoding.DecodeString(env.BodyB64); err == nil {
				body = dec
			}
			props = env.Properties
			props.DeliveryCount = deliveryAttempt
			for k, v := range env.AppProps {
				appProps[k] = v
			}
		}
	}

	for k, v := range attrs {
		if isInternalSBAttr(k) {
			continue
		}
		switch attrs["_t."+k] {
		case "bool":
			if b, err := strconv.ParseBool(v); err == nil {
				appProps[k] = b
				continue
			}
		case "int64":
			if n, err := strconv.ParseInt(v, 10, 64); err == nil {
				appProps[k] = n
				continue
			}
		case "double":
			if f, err := strconv.ParseFloat(v, 64); err == nil {
				appProps[k] = f
				continue
			}
		}
		appProps[k] = v
	}

	msgID := attrs["_sb_id"]
	if msgID == "" {
		msgID = attrs["ce-id"]
	}
	if msgID == "" {
		msgID = psMsgID
	}
	if props.MessageId == "" {
		props.MessageId = msgID
	}
	if props.Label == "" {
		props.Label = attrs["_sb_subject"]
		if props.Label == "" {
			props.Label = attrs["ce-subject"]
		}
	}
	if props.Subject == "" {
		props.Subject = props.Label
	}
	if props.ContentType == "" {
		props.ContentType = attrs["content-type"]
	}
	if props.CorrelationId == "" {
		props.CorrelationId = attrs["correlation-id"]
	}
	if props.ReplyTo == "" {
		props.ReplyTo = attrs["_sb_reply_to"]
	}
	if props.To == "" {
		props.To = attrs["_sb_to"]
	}
	if props.SessionId == "" {
		props.SessionId = attrs["_sb_session_id"]
		if props.SessionId == "" {
			props.SessionId = orderingKey
		}
	}
	if props.ReplyToSessionId == "" {
		props.ReplyToSessionId = attrs["_sb_reply_to_session_id"]
	}
	if props.DeadLetterReason == "" {
		props.DeadLetterReason = attrs["DeadLetterReason"]
	}
	if props.DeadLetterErrorDescription == "" {
		props.DeadLetterErrorDescription = attrs["DeadLetterErrorDescription"]
	}
	if rawSeq := attrs["_sb_seq"]; rawSeq != "" {
		if parsed, err := strconv.ParseInt(rawSeq, 10, 64); err == nil && parsed > 0 {
			seq = parsed
		}
	}
	if seq <= 0 {
		seq = pubTime.UTC().UnixMicro()
		if seq <= 0 {
			seq = 1
		}
	}
	props.SequenceNumber = seq
	props.EnqueuedTimeUtc = formatRFC1123UTC(pubTime)

	attrCopy := make(map[string]string, len(attrs))
	for k, v := range attrs {
		attrCopy[k] = v
	}

	return Message{
		MessageID:       msgID,
		Body:            body,
		ContentType:     props.ContentType,
		Properties:      props,
		AppProperties:   appProps,
		Attributes:      attrCopy,
		SequenceNumber:  seq,
		DeliveryCount:   deliveryAttempt,
		EnqueuedTimeUtc: pubTime,
		OrderingKey:     orderingKey,
	}
}

func isInternalSBAttr(k string) bool {
	if k == "ce-actorsubject" || k == "ce-id" || k == "ce-subject" ||
		k == "content-type" || k == "correlation-id" {
		return true
	}
	for _, p := range []string{"_bridge_", "googclient_", "x-bridge-", "_t.", "_sb_", "_qs_"} {
		if strings.HasPrefix(k, p) {
			return true
		}
	}
	return false
}

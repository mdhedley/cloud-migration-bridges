package sqssns

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
)

var (
	ErrQueueNotFound        = errors.New("sqssns: queue does not exist")
	ErrTopicNotFound        = errors.New("sqssns: topic does not exist")
	ErrSubscriptionNotFound = errors.New("sqssns: subscription does not exist")
	ErrInvalidParameter     = errors.New("sqssns: invalid parameter value")
)

// QueueMeta describes a provisioned SQS queue and its backing Pub/Sub names.
type QueueMeta struct {
	Name                      string
	ShortID                   string
	TopicName                 string // short name: sqs-<name>
	SubName                   string // short name: sqs-<name>-sub
	Fifo                      bool
	ContentBasedDeduplication bool
	VisibilityTimeoutSeconds  int
	MaximumMessageSize        int
	MessageRetentionSeconds   int
	DelaySeconds              int
	ReceiveWaitTimeSeconds    int
	RedrivePolicy             *RedrivePolicy
	Tags                      map[string]string
	CreatedAt                 time.Time
}

// TopicMeta describes a provisioned SNS topic.
type TopicMeta struct {
	Name        string
	DisplayName string
	Fifo        bool
	TopicName   string // short name: sns-<name>
	Tags        map[string]string
	CreatedAt   time.Time
}

// SubscriptionMeta describes an SNS -> SQS subscription.
type SubscriptionMeta struct {
	ARN                   string
	TopicName             string
	Protocol              string // "sqs"
	Endpoint              string // queue name or ARN
	QueueName             string
	RawMessageDelivery    bool
	FilterPolicyJSON      string
	FilterPolicyScope     string
	Filter                *FilterPolicy
	PendingConfirm        bool
	ConfirmToken          string    `json:"-"`
	confirmTokenHash      [32]byte
	confirmTokenExpiresAt time.Time
	hasConfirmToken       bool
}

const defaultConfirmTokenTTL = 72 * time.Hour

func effectiveConfirmSecret(secret []byte) []byte {
	if len(secret) > 0 {
		return secret
	}
	return nil
}

func computeConfirmTokenMAC(secret []byte, topicName, subARN, nonce string, expiresAt int64) []byte {
	mac := hmac.New(sha256.New, secret)
	writeLP := func(s string) {
		var buf [4]byte
		binary.BigEndian.PutUint32(buf[:], uint32(len(s)))
		_, _ = mac.Write(buf[:])
		_, _ = mac.Write([]byte(s))
	}
	writeLP(topicName)
	writeLP(subARN)
	writeLP(nonce)
	var u64 [8]byte
	binary.BigEndian.PutUint64(u64[:], uint64(expiresAt))
	_, _ = mac.Write(u64[:])
	return mac.Sum(nil)
}

type confirmTokenPayload struct {
	TopicName string `json:"t"`
	SubARN    string `json:"s"`
	Nonce     string `json:"n"`
	ExpiresAt int64  `json:"e"`
	Sig       string `json:"sig"`
}

func issueConfirmToken(secret []byte, ttl time.Duration, clock func() time.Time, meta *SubscriptionMeta) (string, error) {
	if len(secret) == 0 {
		return "", errors.New("sqssns: missing confirm token secret")
	}
	if ttl <= 0 {
		ttl = defaultConfirmTokenTTL
	}
	if clock == nil {
		clock = time.Now
	}
	var nonceBytes [16]byte
	if _, err := rand.Read(nonceBytes[:]); err != nil {
		return "", err
	}
	nonce := hex.EncodeToString(nonceBytes[:])
	exp := clock().UTC().Add(ttl)
	expUnix := exp.Unix()
	sig := hex.EncodeToString(computeConfirmTokenMAC(secret, meta.TopicName, meta.ARN, nonce, expUnix))
	raw, err := json.Marshal(confirmTokenPayload{
		TopicName: meta.TopicName,
		SubARN:    meta.ARN,
		Nonce:     nonce,
		ExpiresAt: expUnix,
		Sig:       sig,
	})
	if err != nil {
		return "", err
	}
	tok := base64.RawURLEncoding.EncodeToString(raw)
	meta.ConfirmToken = tok
	meta.confirmTokenHash = sha256.Sum256([]byte(tok))
	meta.confirmTokenExpiresAt = exp
	meta.hasConfirmToken = true
	return tok, nil
}

func verifyAndConsumeConfirmToken(secret []byte, clock func() time.Time, topicName, token string, subs []SubscriptionMeta) (int, error) {
	trimmed := strings.TrimSpace(token)
	if trimmed == "" {
		return -1, invalidParamErr("ConfirmSubscription requires a non-empty Token.")
	}
	raw, err := base64.RawURLEncoding.DecodeString(trimmed)
	if err != nil {
		return -1, invalidParamErr("Invalid confirmation token.")
	}
	var payload confirmTokenPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return -1, invalidParamErr("Invalid confirmation token.")
	}
	if payload.TopicName != topicName || payload.SubARN == "" || payload.Nonce == "" || payload.ExpiresAt <= 0 {
		return -1, invalidParamErr("Invalid confirmation token.")
	}
	if len(payload.Sig) != sha256.Size*2 || payload.Sig != strings.ToLower(payload.Sig) {
		return -1, invalidParamErr("Invalid confirmation token.")
	}
	sigBytes, err := hex.DecodeString(payload.Sig)
	if err != nil || len(sigBytes) != sha256.Size {
		return -1, invalidParamErr("Invalid confirmation token.")
	}
	if len(secret) == 0 {
		return -1, invalidParamErr("Invalid confirmation token.")
	}
	expected := computeConfirmTokenMAC(secret, payload.TopicName, payload.SubARN, payload.Nonce, payload.ExpiresAt)
	if !hmac.Equal(sigBytes, expected) {
		return -1, invalidParamErr("Invalid confirmation token.")
	}
	if clock == nil {
		clock = time.Now
	}
	now := clock().UTC()
	if now.Unix() > payload.ExpiresAt {
		return -1, invalidParamErr("Confirmation token has expired.")
	}
	tokHash := sha256.Sum256([]byte(trimmed))
	for i := range subs {
		if subs[i].ARN != payload.SubARN {
			continue
		}
		if !subs[i].hasConfirmToken {
			return -1, invalidParamErr("Confirmation token has already been used.")
		}
		if now.After(subs[i].confirmTokenExpiresAt) {
			return -1, invalidParamErr("Confirmation token has expired.")
		}
		if subtle.ConstantTimeCompare(subs[i].confirmTokenHash[:], tokHash[:]) != 1 {
			return -1, invalidParamErr("Invalid confirmation token.")
		}
		return i, nil
	}
	return -1, subscriptionNotFoundErr(payload.SubARN)
}

// ReceivedMsg represents a message pulled from the backing store.
type ReceivedMsg struct {
	MessageID       string
	AckID           string
	Body            string
	Attributes      map[string]string
	OrderingKey     string
	PublishTime     time.Time
	DeliveryAttempt int
}

// PublishReq encapsulates a message publish onto a queue or topic.
type PublishReq struct {
	Body         string
	Attributes   map[string]string
	OrderingKey  string
	Delay        time.Duration
	PreMessageID string
}

// QueueBroker abstracts the backing message store (MemoryDriver or PubSubDriver).
type QueueBroker interface {
	BackendName() string
	HealthCheck(ctx context.Context) error
	Close() error

	// Queue lifecycle & metadata
	QueueExists(ctx context.Context, queueName string) bool
	GetQueue(ctx context.Context, queueName string) (QueueMeta, bool)
	ListQueues(ctx context.Context, prefix string) ([]QueueMeta, error)
	ListDeadLetterSourceQueues(ctx context.Context, dlqName string) ([]QueueMeta, error)
	CreateQueue(ctx context.Context, seed QueueSeed, tags map[string]string) (QueueMeta, error)
	SetQueueAttributes(ctx context.Context, queueName string, attrs map[string]string) error
	DeleteQueue(ctx context.Context, queueName string) error
	TagQueue(ctx context.Context, queueName string, tags map[string]string) error
	UntagQueue(ctx context.Context, queueName string, keys []string) error
	ListQueueTags(ctx context.Context, queueName string) (map[string]string, error)
	ApproximateDepth(ctx context.Context, queueName string) (visible int, inFlight int, delayed int)

	// SQS Data Plane
	PublishToQueue(ctx context.Context, queueName string, req PublishReq) (string, error)
	PullQueue(ctx context.Context, queueName string, maxMessages int, wait time.Duration) ([]ReceivedMsg, error)
	Acknowledge(ctx context.Context, subName string, ackIDs ...string) error
	ModifyAckDeadline(ctx context.Context, subName string, ackID string, deadline time.Duration) error
	SeekQueue(ctx context.Context, queueName string, target time.Time) error

	// SNS Topic & Subscription lifecycle
	TopicExists(ctx context.Context, topicName string) bool
	GetTopic(ctx context.Context, topicName string) (TopicMeta, bool)
	ListTopics(ctx context.Context) ([]TopicMeta, error)
	CreateTopic(ctx context.Context, seed TopicSeed, tags map[string]string) (TopicMeta, error)
	SetTopicAttributes(ctx context.Context, topicName, attrName, attrVal string) error
	DeleteTopic(ctx context.Context, topicName string) error
	PublishToTopic(ctx context.Context, topicName string, subject string, req PublishReq, userAttrs map[string]MessageAttribute) (string, error)
	Subscribe(ctx context.Context, topicName, proto, endpoint string, attrs map[string]string) (SubscriptionMeta, error)
	ConfirmSubscription(ctx context.Context, topicName, token string) (SubscriptionMeta, error)
	Unsubscribe(ctx context.Context, subARN string) error
	GetSubscription(ctx context.Context, subARN string) (SubscriptionMeta, bool)
	SetSubscriptionAttributes(ctx context.Context, subARN, attrName, attrVal string) error
	ListSubscriptions(ctx context.Context, topicName string) ([]SubscriptionMeta, error)
	TagResource(ctx context.Context, arn string, tags map[string]string) error
	UntagResource(ctx context.Context, arn string, keys []string) error
	ListTagsForResource(ctx context.Context, arn string) (map[string]string, error)
}

func queueNotFoundErr(queueName string) error {
	return &errmap.DomainError{
		Kind:           errmap.KindContainerNotFound,
		HTTPStatus:     http.StatusBadRequest,
		Code:           "QueueDoesNotExist",
		QueryErrorCode: "AWS.SimpleQueueService.NonExistentQueue;Sender",
		Message:        fmt.Sprintf("The specified queue %q does not exist.", queueName),
	}
}

func topicNotFoundErr(topicName string) error {
	return &errmap.DomainError{
		Kind:       errmap.KindNotFound,
		HTTPStatus: http.StatusNotFound,
		Code:       "NotFound",
		Message:    fmt.Sprintf("Topic %q does not exist.", topicName),
	}
}

func subscriptionNotFoundErr(subARN string) error {
	return &errmap.DomainError{
		Kind:       errmap.KindNotFound,
		HTTPStatus: http.StatusNotFound,
		Code:       "NotFound",
		Message:    fmt.Sprintf("Subscription %q does not exist.", subARN),
	}
}

func sanitizeSubShortID(queueName string) string {
	b := make([]byte, 0, len(queueName))
	for i := 0; i < len(queueName); i++ {
		c := queueName[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' {
			b = append(b, c)
		} else {
			b = append(b, '_')
		}
	}
	if len(b) == 0 {
		return "q"
	}
	return string(b)
}

func buildSNSEnvelopeJSON(msgID, topicARN, subject, body string, attrs map[string]MessageAttribute, ts time.Time) string {
	type snsEnvAttr struct {
		Type  string `json:"Type"`
		Value string `json:"Value"`
	}
	envAttrs := make(map[string]snsEnvAttr, len(attrs))
	for k, v := range attrs {
		if IsInternalAttribute(k) {
			continue
		}
		val := v.StringValue
		if strings.HasPrefix(v.DataType, "Binary") {
			val = string(v.BinaryValue)
		}
		envAttrs[k] = snsEnvAttr{Type: v.DataType, Value: val}
	}
	doc := map[string]any{
		"Type":              "Notification",
		"MessageId":         msgID,
		"TopicArn":          topicARN,
		"Subject":           subject,
		"Message":           body,
		"Timestamp":         ts.UTC().Format(time.RFC3339Nano),
		"MessageAttributes": envAttrs,
	}
	raw, _ := json.Marshal(doc)
	return string(raw)
}

// purgeTracker tracks per-queue 60s PurgeQueue cooldowns.
type purgeTracker struct {
	mu    sync.Mutex
	times map[string]time.Time
	clock func() time.Time
}

func newPurgeTracker(clock func() time.Time) *purgeTracker {
	if clock == nil {
		clock = time.Now
	}
	return &purgeTracker{
		times: make(map[string]time.Time),
		clock: clock,
	}
}

func (p *purgeTracker) checkAndRecord(queueName string, disableCooldown bool) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.clock()
	if !disableCooldown {
		if last, ok := p.times[queueName]; ok && now.Sub(last) < PurgeCooldown {
			return &errmap.DomainError{
				Kind:           errmap.KindPermissionDenied,
				HTTPStatus:     http.StatusForbidden,
				Code:           "PurgeQueueInProgress",
				QueryErrorCode: "AWS.SimpleQueueService.PurgeQueueInProgress;Sender",
				Message:        fmt.Sprintf("Only one PurgeQueue operation on %s is allowed every 60 seconds.", queueName),
			}
		}
	}
	p.times[queueName] = now
	return nil
}

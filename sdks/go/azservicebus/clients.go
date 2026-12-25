package azservicebus

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	pubsub "cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"github.com/google/uuid"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/sbcore"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
	"google.golang.org/api/option"
	"google.golang.org/grpc/metadata"
)

const (
	MaxSBMessageBytes           = 1_048_576
	MaxQueueMessageBytes        = 65_536
	MaxPubSubAckDeadlineSeconds = 600
	MaxPubSubAttrValueBytes     = 1024
	DefaultLockDurationSeconds  = 60
)

type strictEnvelopePayload struct {
	BodyB64    string                  `json:"body_b64"`
	Properties sbcore.BrokerProperties `json:"properties"`
	AppProps   map[string]any          `json:"app_props"`
}

func encodeStrictEnvelope(msg Message, messageID string) ([]byte, error) {
	props := sbcore.BrokerProperties{
		MessageId:     messageID,
		Subject:       msg.Subject,
		Label:         msg.Subject,
		ContentType:   msg.ContentType,
		CorrelationId: msg.CorrelationID,
		SessionId:     msg.SessionID,
		PartitionKey:  msg.PartitionKey,
		ReplyTo:       msg.ReplyTo,
		To:            msg.To,
	}
	appProps := msg.ApplicationProperties
	if appProps == nil {
		appProps = map[string]any{}
	}
	env := strictEnvelopePayload{
		BodyB64:    base64.StdEncoding.EncodeToString(msg.Body),
		Properties: props,
		AppProps:   appProps,
	}
	return json.Marshal(env)
}

func decodeStrictEnvelope(data []byte) ([]byte, sbcore.BrokerProperties, map[string]any, error) {
	var env strictEnvelopePayload
	if err := json.Unmarshal(data, &env); err != nil {
		return nil, sbcore.BrokerProperties{}, nil, &BridgeError{
			Code:       "InvalidArgument",
			Message:    fmt.Sprintf("Invalid STRICT_ENVELOPE payload: %v", err),
			StatusCode: 400,
			Sentinel:   ErrInvalidArgument,
			Cause:      err,
		}
	}
	var rawMap map[string]json.RawMessage
	if err := json.Unmarshal(data, &rawMap); err != nil {
		return nil, sbcore.BrokerProperties{}, nil, &BridgeError{
			Code:       "InvalidArgument",
			Message:    fmt.Sprintf("Invalid STRICT_ENVELOPE payload: %v", err),
			StatusCode: 400,
			Sentinel:   ErrInvalidArgument,
			Cause:      err,
		}
	}
	rawBodyField, hasBody := rawMap["body_b64"]
	if !hasBody || len(rawBodyField) == 0 || rawBodyField[0] != '"' {
		return nil, sbcore.BrokerProperties{}, nil, &BridgeError{
			Code:       "InvalidArgument",
			Message:    "Invalid STRICT_ENVELOPE payload: missing or non-string body_b64",
			StatusCode: 400,
			Sentinel:   ErrInvalidArgument,
		}
	}
	body, err := base64.StdEncoding.DecodeString(env.BodyB64)
	if err != nil {
		return nil, sbcore.BrokerProperties{}, nil, &BridgeError{
			Code:       "InvalidArgument",
			Message:    fmt.Sprintf("Invalid STRICT_ENVELOPE payload: invalid base64 body_b64: %v", err),
			StatusCode: 400,
			Sentinel:   ErrInvalidArgument,
			Cause:      err,
		}
	}
	return body, env.Properties, env.AppProps, nil
}

type PulledMessage struct {
	AckID           string
	MessageID       string
	Data            []byte
	Attributes      map[string]string
	OrderingKey     string
	DeliveryAttempt int32
}

type PubSubTransport interface {
	CreateTopic(ctx context.Context, topicPath string) error
	CreateSubscription(ctx context.Context, subPath, topicPath string, enableOrdering bool) error
	Publish(ctx context.Context, topicPath string, data []byte, attrs map[string]string, orderingKey string) (string, error)
	Pull(ctx context.Context, subPath string, maxMessages int32) ([]PulledMessage, error)
	Acknowledge(ctx context.Context, subPath string, ackIDs []string) error
	ModifyAckDeadline(ctx context.Context, subPath string, ackIDs []string, seconds int32) error
}

type gcpPubSubTransport struct {
	client *pubsub.Client
}

func (t *gcpPubSubTransport) CreateTopic(ctx context.Context, topicPath string) error {
	_, err := t.client.TopicAdminClient.CreateTopic(ctx, &pubsubpb.Topic{Name: topicPath})
	return err
}

func (t *gcpPubSubTransport) CreateSubscription(ctx context.Context, subPath, topicPath string, enableOrdering bool) error {
	_, err := t.client.SubscriptionAdminClient.CreateSubscription(ctx, &pubsubpb.Subscription{
		Name:                  subPath,
		Topic:                 topicPath,
		EnableMessageOrdering: enableOrdering,
	})
	return err
}

func (t *gcpPubSubTransport) Publish(ctx context.Context, topicPath string, data []byte, attrs map[string]string, orderingKey string) (string, error) {
	pub := t.client.Publisher(topicPath)
	defer pub.Stop()
	if orderingKey != "" {
		pub.EnableMessageOrdering = true
	}
	res := pub.Publish(ctx, &pubsub.Message{
		Data:        data,
		Attributes:  attrs,
		OrderingKey: orderingKey,
	})
	return res.Get(ctx)
}

func (t *gcpPubSubTransport) Pull(ctx context.Context, subPath string, maxMessages int32) ([]PulledMessage, error) {
	resp, err := t.client.SubscriptionAdminClient.Pull(ctx, &pubsubpb.PullRequest{
		Subscription: subPath,
		MaxMessages:  maxMessages,
	})
	if err != nil {
		return nil, err
	}
	out := make([]PulledMessage, 0, len(resp.ReceivedMessages))
	for _, rm := range resp.ReceivedMessages {
		if rm.Message == nil {
			continue
		}
		out = append(out, PulledMessage{
			AckID:           rm.AckId,
			MessageID:       rm.Message.MessageId,
			Data:            rm.Message.Data,
			Attributes:      rm.Message.Attributes,
			OrderingKey:     rm.Message.OrderingKey,
			DeliveryAttempt: rm.DeliveryAttempt,
		})
	}
	return out, nil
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

type ClientOptions struct {
	ProjectID       string
	AccountName     string
	QueueName       string
	SchemaMode      core.SchemaMode
	BoundAuditActor *core.AuditActor
	PubSubClient    *pubsub.Client
	Transport       PubSubTransport
	ClientOptions   []option.ClientOption
}

type Message struct {
	Body                  []byte
	MessageID             string
	Subject               string
	ContentType           string
	CorrelationID         string
	SessionID             string
	PartitionKey          string
	ReplyTo               string
	To                    string
	ApplicationProperties map[string]any
}

type ReceivedMessage struct {
	Body                  []byte
	MessageID             string
	LockToken             string
	DeliveryTag           []byte
	SequenceNumber        int64
	DeliveryCount         int32
	Subject               string
	ContentType           string
	CorrelationID         string
	SessionID             string
	ApplicationProperties map[string]string
}

type QueueMessage struct {
	MessageID    string
	MessageText  string
	PopReceipt   string
	DequeueCount int32
}

type lockEntry struct {
	subPath string
	ackID   string
}

type Client struct {
	*core.BridgeClient[*pubsub.Client]
	projectID  string
	transport  PubSubTransport
	ownsClient bool
	mu         *sync.Mutex
	locks      map[string]lockEntry
}

func resolveProjectID(explicit string) (string, error) {
	if p := strings.TrimSpace(explicit); p != "" {
		return p, nil
	}
	if p := strings.TrimSpace(os.Getenv("GOOGLE_CLOUD_PROJECT")); p != "" {
		return p, nil
	}
	if p := strings.TrimSpace(os.Getenv("GCP_PROJECT")); p != "" {
		return p, nil
	}
	return "", errors.New("azservicebus: project ID is required (set ClientOptions.ProjectID or GOOGLE_CLOUD_PROJECT)")
}

func NewClient(ctx context.Context, opts ClientOptions) (*Client, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	proj, err := resolveProjectID(opts.ProjectID)
	if err != nil {
		return nil, err
	}
	ps := opts.PubSubClient
	owns := false
	if ps == nil && (opts.Transport == nil || len(opts.ClientOptions) > 0) {
		ps, err = pubsub.NewClient(ctx, proj, opts.ClientOptions...)
		if err != nil {
			return nil, fmt.Errorf("azservicebus: create pubsub client: %w", err)
		}
		owns = true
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
	tr := opts.Transport
	if tr == nil {
		tr = &gcpPubSubTransport{client: ps}
	}
	return &Client{
		BridgeClient: bc,
		projectID:    proj,
		transport:    tr,
		ownsClient:   owns,
		mu:           &sync.Mutex{},
		locks:        make(map[string]lockEntry),
	}, nil
}

func (c *Client) Close() error {
	if c.ownsClient && c.Native() != nil {
		return c.Native().Close()
	}
	return nil
}

func (c *Client) ForAuditActor(actor core.AuditActor) *Client {
	return &Client{
		BridgeClient: c.BridgeClient.WithBoundAuditActor(actor),
		projectID:    c.projectID,
		transport:    c.transport,
		ownsClient:   false,
		mu:           c.mu,
		locks:        c.locks,
	}
}

func (c *Client) WithAuditActor(actor core.AuditActor) *Client {
	return c.ForAuditActor(actor)
}

func ClampAckDeadline(seconds int32) int32 {
	return sbcore.ClampAckDeadline(seconds)
}

// IsReservedApplicationProperty reports whether key collides with bridge-internal Pub/Sub metadata.
func IsReservedApplicationProperty(key string) bool {
	return sbcore.IsInternalSBAttribute(key)
}

func sanitizeID(name string) string {
	return sbcore.SanitizeID(name)
}

func (c *Client) auditContext(ctx context.Context, op string) (context.Context, core.AuditHeaders) {
	headers := c.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "servicebus." + op})
	if headers.RequestReason != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, core.MetadataRequestReason, headers.RequestReason)
	}
	return ctx, headers
}

func (c *Client) stampAttributes(ctx context.Context, base map[string]string, op string) (context.Context, map[string]string) {
	ctx, headers := c.auditContext(ctx, op)
	out := make(map[string]string, len(base)+len(headers.PubSubAttributes))
	for k, v := range base {
		out[k] = v
	}
	for k, v := range headers.PubSubAttributes {
		out[k] = v
	}
	return ctx, out
}

func (c *Client) EnsureQueue(ctx context.Context, queueName string, requiresSession bool) (string, error) {
	short := "sb-" + sanitizeID(queueName)
	topicPath := fmt.Sprintf("projects/%s/topics/%s", c.projectID, short)
	subPath := fmt.Sprintf("projects/%s/subscriptions/%s-sub", c.projectID, short)
	callCtx, _ := c.auditContext(ctx, "CreateQueue")
	if err := c.transport.CreateTopic(callCtx, topicPath); err != nil && !IsAlreadyExists(err) {
		return "", MapPubSubError(err)
	}
	if err := c.transport.CreateSubscription(callCtx, subPath, topicPath, requiresSession); err != nil && !IsAlreadyExists(err) {
		return "", MapPubSubError(err)
	}
	return topicPath, nil
}

type Sender struct {
	client     *Client
	entityName string
}

func (c *Client) NewSender(queueOrTopicName string) *Sender {
	return &Sender{client: c, entityName: strings.Trim(queueOrTopicName, "/")}
}

func (s *Sender) SendMessages(ctx context.Context, messages []Message) ([]string, error) {
	total := 0
	for _, m := range messages {
		for k := range m.ApplicationProperties {
			if IsReservedApplicationProperty(k) {
				return nil, &BridgeError{
					Code:       "InvalidArgument",
					Message:    fmt.Sprintf("application property %q is reserved for internal bridge metadata", k),
					StatusCode: 400,
					Sentinel:   ErrInvalidArgument,
				}
			}
		}
		total += len(m.Body)
	}
	if total > MaxSBMessageBytes {
		return nil, &BridgeError{Code: "MessageSizeExceeded", Message: fmt.Sprintf("batch payload %d exceeds %d bytes", total, MaxSBMessageBytes), StatusCode: 413, Sentinel: ErrMessageSizeExceeded}
	}
	topicPath := fmt.Sprintf("projects/%s/topics/sb-%s", s.client.projectID, sanitizeID(s.entityName))
	ids := make([]string, 0, len(messages))
	for _, msg := range messages {
		if len(msg.Body) > MaxSBMessageBytes {
			return nil, &BridgeError{Code: "MessageSizeExceeded", Message: "message payload exceeds limit", StatusCode: 413, Sentinel: ErrMessageSizeExceeded}
		}
		mid := msg.MessageID
		if mid == "" {
			mid = uuid.NewString()
		}
		attrs := map[string]string{
			"ce-id":  mid,
			"_sb_id": mid,
		}
		if msg.Subject != "" {
			attrs["ce-subject"] = msg.Subject
			attrs["_sb_subject"] = msg.Subject
		}
		if msg.ContentType != "" {
			attrs["content-type"] = msg.ContentType
		}
		if msg.CorrelationID != "" {
			attrs["correlation-id"] = msg.CorrelationID
		}
		if msg.SessionID != "" {
			attrs["_sb_session_id"] = msg.SessionID
		}
		if msg.ReplyTo != "" {
			attrs["_sb_reply_to"] = msg.ReplyTo
		}
		if msg.To != "" {
			attrs["_sb_to"] = msg.To
		}
		strictMode := s.client.SchemaMode() == core.StrictEnvelope
		for k, v := range msg.ApplicationProperties {
			vs := fmt.Sprint(v)
			if strictMode && len(vs) > MaxPubSubAttrValueBytes {
				continue
			}
			attrs[k] = vs
		}
		payload := msg.Body
		if strictMode {
			encoded, err := encodeStrictEnvelope(msg, mid)
			if err != nil {
				return nil, &BridgeError{Code: "InvalidArgument", Message: fmt.Sprintf("encode STRICT_ENVELOPE: %v", err), StatusCode: 400, Sentinel: ErrInvalidArgument, Cause: err}
			}
			payload = encoded
			attrs["_bridge_envelope"] = "strict"
		}
		callCtx, stamped := s.client.stampAttributes(ctx, attrs, "SendMessage")
		ordKey := msg.SessionID
		if ordKey == "" {
			ordKey = msg.PartitionKey
		}
		id, err := s.client.transport.Publish(callCtx, topicPath, payload, stamped, ordKey)
		if err != nil {
			return nil, MapPubSubError(err)
		}
		ids = append(ids, id)
	}
	return ids, nil
}

type Receiver struct {
	client              *Client
	entityName          string
	subscriptionName    string
	lockDurationSeconds int32
	sessionID           string
}

func (c *Client) NewReceiverForQueue(queueName string, lockDurationSeconds int32, sessionID string) *Receiver {
	if lockDurationSeconds <= 0 {
		lockDurationSeconds = DefaultLockDurationSeconds
	}
	return &Receiver{
		client:              c,
		entityName:          strings.Trim(queueName, "/"),
		lockDurationSeconds: lockDurationSeconds,
		sessionID:           sessionID,
	}
}

func (c *Client) NewReceiverForSubscription(topicName, subscriptionName string, lockDurationSeconds int32, sessionID string) *Receiver {
	if lockDurationSeconds <= 0 {
		lockDurationSeconds = DefaultLockDurationSeconds
	}
	return &Receiver{
		client:              c,
		entityName:          strings.Trim(topicName, "/"),
		subscriptionName:    strings.Trim(subscriptionName, "/"),
		lockDurationSeconds: lockDurationSeconds,
		sessionID:           sessionID,
	}
}

func (r *Receiver) subPath(dlq bool) string {
	base := "sb-" + sanitizeID(r.entityName)
	var name string
	if r.subscriptionName != "" {
		name = base + "-sub-" + sanitizeID(r.subscriptionName)
		if dlq {
			name += "-dlq-sub"
		}
	} else if dlq {
		name = base + "-dlq-sub"
	} else {
		name = base + "-sub"
	}
	return fmt.Sprintf("projects/%s/subscriptions/%s", r.client.projectID, name)
}

func (r *Receiver) dlqTopicPath() string {
	base := "sb-" + sanitizeID(r.entityName)
	name := base + "-dlq"
	if r.subscriptionName != "" {
		name = base + "-sub-" + sanitizeID(r.subscriptionName) + "-dlq"
	}
	return fmt.Sprintf("projects/%s/topics/%s", r.client.projectID, name)
}

func (r *Receiver) ReceiveMessages(ctx context.Context, maxMessages int32) ([]ReceivedMessage, error) {
	if maxMessages <= 0 {
		return nil, &BridgeError{Code: "InvalidArgument", Message: "maxMessages must be > 0", StatusCode: 400, Sentinel: ErrInvalidArgument}
	}
	subPath := r.subPath(false)
	callCtx, _ := r.client.auditContext(ctx, "ReceiveMessages")
	pulled, err := r.client.transport.Pull(callCtx, subPath, maxMessages)
	if err != nil {
		return nil, MapPubSubError(err)
	}
	clamped := ClampAckDeadline(r.lockDurationSeconds)
	out := make([]ReceivedMessage, 0, len(pulled))
	for _, rm := range pulled {
		body := rm.Data
		var envProps sbcore.BrokerProperties
		var envAppProps map[string]any
		if rm.Attributes["_bridge_envelope"] == "strict" {
			var err error
			body, envProps, envAppProps, err = decodeStrictEnvelope(rm.Data)
			if err != nil {
				return nil, err
			}
		}
		msgSession := rm.Attributes["_sb_session_id"]
		if msgSession == "" {
			msgSession = envProps.SessionId
		}
		if msgSession == "" {
			msgSession = rm.OrderingKey
		}
		if r.sessionID != "" && msgSession != r.sessionID {
			if err := r.client.transport.ModifyAckDeadline(callCtx, subPath, []string{rm.AckID}, 0); err != nil {
				return nil, MapPubSubError(err)
			}
			continue
		}
		if err := r.client.transport.ModifyAckDeadline(callCtx, subPath, []string{rm.AckID}, clamped); err != nil {
			return nil, MapPubSubError(err)
		}
		lockUUID := uuid.New()
		lockToken := lockUUID.String()
		deliveryTag := UUIDToDotNetGuidBytes(lockUUID)
		r.client.mu.Lock()
		r.client.locks[lockToken] = lockEntry{subPath: subPath, ackID: rm.AckID}
		r.client.mu.Unlock()

		appProps := make(map[string]string)
		for k, v := range envAppProps {
			if sbcore.IsInternalSBAttribute(k) {
				continue
			}
			appProps[k] = fmt.Sprint(v)
		}
		for k, v := range rm.Attributes {
			if sbcore.IsInternalSBAttribute(k) {
				continue
			}
			if _, exists := appProps[k]; !exists {
				appProps[k] = v
			}
		}
		msgID := envProps.MessageId
		if msgID == "" {
			msgID = rm.Attributes["_sb_id"]
		}
		if msgID == "" {
			msgID = rm.Attributes["ce-id"]
		}
		if msgID == "" {
			msgID = rm.MessageID
		}
		subject := envProps.Subject
		if subject == "" {
			subject = envProps.Label
		}
		if subject == "" {
			subject = rm.Attributes["_sb_subject"]
		}
		if subject == "" {
			subject = rm.Attributes["ce-subject"]
		}
		contentType := envProps.ContentType
		if contentType == "" {
			contentType = rm.Attributes["content-type"]
		}
		correlationID := envProps.CorrelationId
		if correlationID == "" {
			correlationID = rm.Attributes["correlation-id"]
		}
		seqNum := envProps.SequenceNumber
		if seqNum <= 0 {
			if rawSeq := rm.Attributes["_sb_seq"]; rawSeq != "" {
				if parsedSeq, err := strconv.ParseInt(rawSeq, 10, 64); err == nil && parsedSeq > 0 {
					seqNum = parsedSeq
				}
			}
		}
		if seqNum <= 0 {
			seqNum = time.Now().UnixMicro()
		}
		dc := rm.DeliveryAttempt
		if dc < 1 {
			dc = 1
		}
		out = append(out, ReceivedMessage{
			Body:                  body,
			MessageID:             msgID,
			LockToken:             lockToken,
			DeliveryTag:           deliveryTag,
			SequenceNumber:        seqNum,
			DeliveryCount:         dc,
			Subject:               subject,
			ContentType:           contentType,
			CorrelationID:         correlationID,
			SessionID:             msgSession,
			ApplicationProperties: appProps,
		})
	}
	return out, nil
}

func (r *Receiver) consumeLock(lockToken string) (lockEntry, bool) {
	r.client.mu.Lock()
	defer r.client.mu.Unlock()
	e, ok := r.client.locks[lockToken]
	if ok {
		delete(r.client.locks, lockToken)
	}
	return e, ok
}

func (r *Receiver) CompleteMessage(ctx context.Context, msg ReceivedMessage) error {
	e, ok := r.consumeLock(msg.LockToken)
	if !ok {
		return &BridgeError{Code: "MessageLockLost", Message: "lock lost or already settled", StatusCode: 410, Sentinel: ErrMessageLockLost}
	}
	callCtx, _ := r.client.auditContext(ctx, "CompleteMessage")
	return MapPubSubError(r.client.transport.Acknowledge(callCtx, e.subPath, []string{e.ackID}))
}

func (r *Receiver) AbandonMessage(ctx context.Context, msg ReceivedMessage) error {
	e, ok := r.consumeLock(msg.LockToken)
	if !ok {
		return &BridgeError{Code: "MessageLockLost", Message: "lock lost or already settled", StatusCode: 410, Sentinel: ErrMessageLockLost}
	}
	callCtx, _ := r.client.auditContext(ctx, "AbandonMessage")
	return MapPubSubError(r.client.transport.ModifyAckDeadline(callCtx, e.subPath, []string{e.ackID}, 0))
}

func (r *Receiver) DeadLetterMessage(ctx context.Context, msg ReceivedMessage, reason, errorDescription string) error {
	e, ok := r.consumeLock(msg.LockToken)
	if !ok {
		return &BridgeError{Code: "MessageLockLost", Message: "lock lost or already settled", StatusCode: 410, Sentinel: ErrMessageLockLost}
	}
	attrs := map[string]string{"_sb_id": msg.MessageID}
	if reason != "" {
		attrs["DeadLetterReason"] = reason
	}
	if errorDescription != "" {
		attrs["DeadLetterErrorDescription"] = errorDescription
	}
	callCtx, stamped := r.client.stampAttributes(ctx, attrs, "DeadLetterMessage")
	if _, err := r.client.transport.Publish(callCtx, r.dlqTopicPath(), msg.Body, stamped, ""); err != nil {
		return MapPubSubError(err)
	}
	return MapPubSubError(r.client.transport.Acknowledge(callCtx, e.subPath, []string{e.ackID}))
}

func (r *Receiver) RenewMessageLock(ctx context.Context, msg ReceivedMessage, lockDurationSeconds int32) error {
	r.client.mu.Lock()
	e, ok := r.client.locks[msg.LockToken]
	r.client.mu.Unlock()
	if !ok {
		return &BridgeError{Code: "MessageLockLost", Message: "lock lost or already settled", StatusCode: 410, Sentinel: ErrMessageLockLost}
	}
	callCtx, _ := r.client.auditContext(ctx, "RenewMessageLock")
	return MapPubSubError(r.client.transport.ModifyAckDeadline(callCtx, e.subPath, []string{e.ackID}, ClampAckDeadline(lockDurationSeconds)))
}

type QueueClient struct {
	*core.BridgeClient[*pubsub.Client]
	projectID   string
	accountName string
	queueName   string
	transport   PubSubTransport
	ownsClient  bool
	mu          *sync.Mutex
	popReceipts map[string]lockEntry
}

func NewQueueClient(ctx context.Context, opts ClientOptions) (*QueueClient, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	proj, err := resolveProjectID(opts.ProjectID)
	if err != nil {
		return nil, err
	}
	acct := strings.TrimSpace(opts.AccountName)
	if acct == "" {
		acct = "default"
	}
	qname := strings.TrimSpace(opts.QueueName)
	if qname == "" {
		qname = "workitems"
	}
	ps := opts.PubSubClient
	owns := false
	if ps == nil && (opts.Transport == nil || len(opts.ClientOptions) > 0) {
		ps, err = pubsub.NewClient(ctx, proj, opts.ClientOptions...)
		if err != nil {
			return nil, fmt.Errorf("azservicebus: create pubsub client: %w", err)
		}
		owns = true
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
	tr := opts.Transport
	if tr == nil {
		tr = &gcpPubSubTransport{client: ps}
	}
	return &QueueClient{
		BridgeClient: bc,
		projectID:    proj,
		accountName:  acct,
		queueName:    qname,
		transport:    tr,
		ownsClient:   owns,
		mu:           &sync.Mutex{},
		popReceipts:  make(map[string]lockEntry),
	}, nil
}

func (q *QueueClient) Close() error {
	if q.ownsClient && q.Native() != nil {
		return q.Native().Close()
	}
	return nil
}

func (q *QueueClient) ForAuditActor(actor core.AuditActor) *QueueClient {
	return &QueueClient{
		BridgeClient: q.BridgeClient.WithBoundAuditActor(actor),
		projectID:    q.projectID,
		accountName:  q.accountName,
		queueName:    q.queueName,
		transport:    q.transport,
		ownsClient:   false,
		mu:           q.mu,
		popReceipts:  q.popReceipts,
	}
}

func (q *QueueClient) topicPath() string {
	return fmt.Sprintf("projects/%s/topics/azq-%s-%s", q.projectID, sanitizeID(q.accountName), sanitizeID(q.queueName))
}

func (q *QueueClient) subPath() string {
	return fmt.Sprintf("projects/%s/subscriptions/azq-%s-%s-sub", q.projectID, sanitizeID(q.accountName), sanitizeID(q.queueName))
}

func (q *QueueClient) Create(ctx context.Context) error {
	headers := q.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "storagequeue.CreateQueue"})
	if headers.RequestReason != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, core.MetadataRequestReason, headers.RequestReason)
	}
	if err := q.transport.CreateTopic(ctx, q.topicPath()); err != nil && !IsAlreadyExists(err) {
		return MapPubSubError(err)
	}
	if err := q.transport.CreateSubscription(ctx, q.subPath(), q.topicPath(), false); err != nil && !IsAlreadyExists(err) {
		return MapPubSubError(err)
	}
	return nil
}

func (q *QueueClient) SendMessage(ctx context.Context, content string) (QueueMessage, error) {
	if len(content) > MaxQueueMessageBytes {
		return QueueMessage{}, &BridgeError{Code: "MessageSizeExceeded", Message: "queue message exceeds 64KiB", StatusCode: 413, Sentinel: ErrMessageSizeExceeded}
	}
	headers := q.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "storagequeue.SendMessage"})
	if headers.RequestReason != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, core.MetadataRequestReason, headers.RequestReason)
	}
	attrs := map[string]string{"_qs_queue": q.queueName}
	for k, v := range headers.PubSubAttributes {
		attrs[k] = v
	}
	id, err := q.transport.Publish(ctx, q.topicPath(), []byte(content), attrs, "")
	if err != nil {
		return QueueMessage{}, MapPubSubError(err)
	}
	return QueueMessage{MessageID: id, MessageText: content, PopReceipt: "pop-" + uuid.NewString()}, nil
}

func (q *QueueClient) ReceiveMessages(ctx context.Context, maxMessages, visibilityTimeoutSeconds int32) ([]QueueMessage, error) {
	if maxMessages < 1 || maxMessages > 32 {
		return nil, &BridgeError{Code: "InvalidArgument", Message: "maxMessages must be 1..32", StatusCode: 400, Sentinel: ErrInvalidArgument}
	}
	sp := q.subPath()
	pulled, err := q.transport.Pull(ctx, sp, maxMessages)
	if err != nil {
		return nil, MapPubSubError(err)
	}
	clamped := ClampAckDeadline(visibilityTimeoutSeconds)
	out := make([]QueueMessage, 0, len(pulled))
	for _, rm := range pulled {
		if err := q.transport.ModifyAckDeadline(ctx, sp, []string{rm.AckID}, clamped); err != nil {
			return nil, MapPubSubError(err)
		}
		pop := "pop-" + uuid.NewString()
		q.mu.Lock()
		q.popReceipts[rm.MessageID+":"+pop] = lockEntry{subPath: sp, ackID: rm.AckID}
		q.mu.Unlock()
		dc := rm.DeliveryAttempt
		if dc < 1 {
			dc = 1
		}
		out = append(out, QueueMessage{
			MessageID:    rm.MessageID,
			MessageText:  string(rm.Data),
			PopReceipt:   pop,
			DequeueCount: dc,
		})
	}
	return out, nil
}

func (q *QueueClient) UpdateMessage(ctx context.Context, messageID, popReceipt string, visibilityTimeoutSeconds int32) (string, error) {
	q.mu.Lock()
	e, ok := q.popReceipts[messageID+":"+popReceipt]
	if ok {
		delete(q.popReceipts, messageID+":"+popReceipt)
	}
	q.mu.Unlock()
	if !ok {
		return "", &BridgeError{Code: "PopReceiptMismatch", Message: "pop receipt mismatch", StatusCode: 400, Sentinel: ErrPopReceiptMismatch}
	}
	if err := q.transport.ModifyAckDeadline(ctx, e.subPath, []string{e.ackID}, ClampAckDeadline(visibilityTimeoutSeconds)); err != nil {
		return "", MapPubSubError(err)
	}
	nextPop := "pop-" + uuid.NewString()
	q.mu.Lock()
	q.popReceipts[messageID+":"+nextPop] = e
	q.mu.Unlock()
	return nextPop, nil
}

func (q *QueueClient) DeleteMessage(ctx context.Context, messageID, popReceipt string) error {
	q.mu.Lock()
	e, ok := q.popReceipts[messageID+":"+popReceipt]
	if ok {
		delete(q.popReceipts, messageID+":"+popReceipt)
	}
	q.mu.Unlock()
	if !ok {
		return &BridgeError{Code: "PopReceiptMismatch", Message: "pop receipt mismatch", StatusCode: 400, Sentinel: ErrPopReceiptMismatch}
	}
	return MapPubSubError(q.transport.Acknowledge(ctx, e.subPath, []string{e.ackID}))
}

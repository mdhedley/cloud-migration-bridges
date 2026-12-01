package awssqssns

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	pubsub "cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

const (
	MaxMessageBytes          = 262144
	MaxBatchEntries          = 10
	MaxVisibilityTimeoutSecs = 43200
	MaxWaitTimeSeconds       = 20
	PurgeCooldown            = 60 * time.Second
	defaultReceiptHMACSecret = "cloud-migration-bridges-stage2-sqs-receipt-secret"
	defaultEndpointBaseURL   = "http://localhost:8083/000000000000"
)

type PulledMessage struct {
	AckID           string
	MessageID       string
	Data            []byte
	Attributes      map[string]string
	OrderingKey     string
	DeliveryAttempt int32
}

type PubSubTransport interface {
	Publish(ctx context.Context, topicPath string, data []byte, attrs map[string]string, orderingKey string) (string, error)
	Pull(ctx context.Context, subPath string, maxMessages int32) ([]PulledMessage, error)
	Acknowledge(ctx context.Context, subPath string, ackIDs []string) error
	ModifyAckDeadline(ctx context.Context, subPath string, ackIDs []string, seconds int32) error
}

type gcpPubSubTransport struct {
	client *pubsub.Client
}

func (t *gcpPubSubTransport) Publish(ctx context.Context, topicPath string, data []byte, attrs map[string]string, orderingKey string) (string, error) {
	pub := t.client.Publisher(topicPath)
	defer pub.Stop()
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
	SchemaMode      core.SchemaMode
	BoundAuditActor *core.AuditActor
	PubSubClient    *pubsub.Client
	Transport       PubSubTransport
	ReceiptSecret   string
	EndpointBaseURL string
	ClientOptions   []option.ClientOption
}

type SendMessageInput struct {
	QueueURL               string
	MessageBody            string
	MessageAttributes      map[string]MessageAttributeValue
	MessageGroupID         string
	MessageDeduplicationID string
	DelaySeconds           int
}

type SendMessageOutput struct {
	MessageID              string
	MD5OfMessageBody       string
	MD5OfMessageAttributes string
	SequenceNumber         string
}

type BatchEntry struct {
	ID                     string
	MessageBody            string
	MessageAttributes      map[string]MessageAttributeValue
	MessageGroupID         string
	MessageDeduplicationID string
	DelaySeconds           int
}

type BatchSuccess struct {
	ID                     string
	MessageID              string
	MD5OfMessageBody       string
	MD5OfMessageAttributes string
	SequenceNumber         string
}

type BatchFailure struct {
	ID          string
	SenderFault bool
	Code        string
	Message     string
}

type SendMessageBatchOutput struct {
	Successful []BatchSuccess
	Failed     []BatchFailure
}

type ReceiveMessageInput struct {
	QueueURL              string
	MaxNumberOfMessages   int
	VisibilityTimeout     *int
	WaitTimeSeconds       int
	MessageAttributeNames []string
	AttributeNames        []string
}

type ReceivedMessage struct {
	MessageID              string
	ReceiptHandle          string
	Body                   string
	MD5OfBody              string
	MessageAttributes      map[string]MessageAttributeValue
	MD5OfMessageAttributes string
	Attributes             map[string]string
}

type SQSClient struct {
	*core.BridgeClient[*pubsub.Client]
	projectID       string
	transport       PubSubTransport
	codec           *ReceiptCodec
	endpointBaseURL string
	ownsClient      bool
	purgeMu         *sync.Mutex
	purgeAt         map[string]time.Time
}

func newOfflinePubSubClient(ctx context.Context, projectID string, copts []option.ClientOption) (*pubsub.Client, error) {
	if len(copts) == 0 {
		copts = []option.ClientOption{
			option.WithoutAuthentication(),
			option.WithEndpoint("127.0.0.1:1"),
			option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
		}
	}
	return pubsub.NewClient(ctx, projectID, copts...)
}

func NewSQSClient(ctx context.Context, opts ClientOptions) (*SQSClient, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	proj := opts.ProjectID
	if proj == "" {
		proj = "local-project"
	}
	ps := opts.PubSubClient
	owns := false
	if ps == nil {
		var err error
		ps, err = newOfflinePubSubClient(ctx, proj, opts.ClientOptions)
		if err != nil {
			return nil, fmt.Errorf("awssqssns: create offline pubsub client: %w", err)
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

	secret := opts.ReceiptSecret
	if secret == "" {
		secret = defaultReceiptHMACSecret
	}
	codec, err := NewReceiptCodec([]byte(secret))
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
	baseURL := strings.TrimRight(opts.EndpointBaseURL, "/")
	if baseURL == "" {
		baseURL = defaultEndpointBaseURL
	}
	return &SQSClient{
		BridgeClient:    bc,
		projectID:       proj,
		transport:       tr,
		codec:           codec,
		endpointBaseURL: baseURL,
		ownsClient:      owns,
		purgeMu:         &sync.Mutex{},
		purgeAt:         make(map[string]time.Time),
	}, nil
}

func (c *SQSClient) Close() error {
	if c.ownsClient && c.Native() != nil {
		return c.Native().Close()
	}
	return nil
}

func (c *SQSClient) ForAuditActor(actor core.AuditActor) *SQSClient {
	return &SQSClient{
		BridgeClient:    c.BridgeClient.WithBoundAuditActor(actor),
		projectID:       c.projectID,
		transport:       c.transport,
		codec:           c.codec,
		endpointBaseURL: c.endpointBaseURL,
		ownsClient:      false,
		purgeMu:         c.purgeMu,
		purgeAt:         c.purgeAt,
	}
}

func (c *SQSClient) WithAuditActor(actor core.AuditActor) *SQSClient {
	return c.ForAuditActor(actor)
}

func (c *SQSClient) GetQueueURL(queueName string) string {
	return c.endpointBaseURL + "/" + extractQueueName(queueName)
}

func (c *SQSClient) SendMessage(ctx context.Context, in SendMessageInput) (SendMessageOutput, error) {
	qName := extractQueueName(in.QueueURL)
	isFIFO := strings.HasSuffix(qName, ".fifo")
	if !isFIFO && (in.MessageGroupID != "" || in.MessageDeduplicationID != "") {
		return SendMessageOutput{}, &BridgeError{Code: "InvalidParameterValue", Message: "MessageGroupId/MessageDeduplicationId only allowed for .fifo queues.", StatusCode: 400}
	}
	if isFIFO && strings.TrimSpace(in.MessageGroupID) == "" {
		return SendMessageOutput{}, &BridgeError{Code: "InvalidParameterValue", Message: "MessageGroupId is required for .fifo queues.", StatusCode: 400}
	}
	if in.DelaySeconds < 0 || in.DelaySeconds > 900 {
		return SendMessageOutput{}, &BridgeError{Code: "InvalidParameterValue", Message: "DelaySeconds must be between 0 and 900.", StatusCode: 400}
	}
	totalBytes := len(in.MessageBody) + attrByteSize(in.MessageAttributes)
	if totalBytes > MaxMessageBytes {
		return SendMessageOutput{}, &BridgeError{Code: "InvalidParameterValue", Message: fmt.Sprintf("Message length %d exceeds maximum %d bytes.", totalBytes, MaxMessageBytes), StatusCode: 400}
	}

	attrs := encodeAttributes(in.MessageAttributes)
	if in.DelaySeconds > 0 {
		attrs["_sqs_deliver_after_ms"] = strconv.FormatInt(time.Now().Add(time.Duration(in.DelaySeconds)*time.Second).UnixMilli(), 10)
	}
	if in.MessageDeduplicationID != "" {
		attrs["_dedup_id"] = in.MessageDeduplicationID
	}

	ctxWithMeta, headers := c.withAuditMetadata(ctx, "sqs.SendMessage")
	attrs = c.stampAuditAttributes(ctx, attrs, headers)

	msgID, err := c.transport.Publish(ctxWithMeta, c.topicPath(qName), []byte(in.MessageBody), attrs, in.MessageGroupID)
	if err != nil {
		return SendMessageOutput{}, MapPubSubError(err, false)
	}
	out := SendMessageOutput{
		MessageID:              msgID,
		MD5OfMessageBody:       MD5OfMessageBody(in.MessageBody),
		MD5OfMessageAttributes: MD5OfMessageAttributes(in.MessageAttributes),
	}
	if isFIFO {
		out.SequenceNumber = strconv.FormatInt(time.Now().UnixNano(), 10)
	}
	return out, nil
}

func (c *SQSClient) SendMessageBatch(ctx context.Context, queueURL string, entries []BatchEntry) (SendMessageBatchOutput, error) {
	if len(entries) == 0 {
		return SendMessageBatchOutput{}, &BridgeError{Code: "EmptyBatchRequest", Message: "Batch request must contain at least one entry.", StatusCode: 400}
	}
	if len(entries) > MaxBatchEntries {
		return SendMessageBatchOutput{}, &BridgeError{Code: "TooManyEntriesInBatchRequest", Message: "Batch request must not exceed 10 entries.", StatusCode: 400}
	}
	seen := make(map[string]struct{}, len(entries))
	totalBytes := 0
	for _, e := range entries {
		if e.ID == "" {
			return SendMessageBatchOutput{}, &BridgeError{Code: "BatchEntryIdsNotDistinct", Message: "Batch entry Id must not be empty.", StatusCode: 400}
		}
		if _, dup := seen[e.ID]; dup {
			return SendMessageBatchOutput{}, &BridgeError{Code: "BatchEntryIdsNotDistinct", Message: "Duplicate batch Id: " + e.ID, StatusCode: 400}
		}
		seen[e.ID] = struct{}{}
		totalBytes += len(e.MessageBody) + attrByteSize(e.MessageAttributes)
	}
	if totalBytes > MaxMessageBytes {
		return SendMessageBatchOutput{}, &BridgeError{Code: "BatchRequestTooLong", Message: "Batch request exceeds 262144 bytes.", StatusCode: 400}
	}

	var out SendMessageBatchOutput
	for _, e := range entries {
		res, err := c.SendMessage(ctx, SendMessageInput{
			QueueURL:               queueURL,
			MessageBody:            e.MessageBody,
			MessageAttributes:      e.MessageAttributes,
			MessageGroupID:         e.MessageGroupID,
			MessageDeduplicationID: e.MessageDeduplicationID,
			DelaySeconds:           e.DelaySeconds,
		})
		if err != nil {
			if errors.Is(err, ErrInvalidParameterValue) {
				var be *BridgeError
				errors.As(err, &be)
				out.Failed = append(out.Failed, BatchFailure{
					ID:          e.ID,
					SenderFault: true,
					Code:        be.Code,
					Message:     be.Message,
				})
				continue
			}
			return SendMessageBatchOutput{}, err
		}
		out.Successful = append(out.Successful, BatchSuccess{
			ID:                     e.ID,
			MessageID:              res.MessageID,
			MD5OfMessageBody:       res.MD5OfMessageBody,
			MD5OfMessageAttributes: res.MD5OfMessageAttributes,
			SequenceNumber:         res.SequenceNumber,
		})
	}
	return out, nil
}

func (c *SQSClient) ReceiveMessage(ctx context.Context, in ReceiveMessageInput) ([]ReceivedMessage, error) {
	maxMsgs := in.MaxNumberOfMessages
	if maxMsgs == 0 {
		maxMsgs = 1
	}
	if maxMsgs < 1 || maxMsgs > MaxBatchEntries {
		return nil, &BridgeError{Code: "InvalidParameterValue", Message: "MaxNumberOfMessages must be between 1 and 10.", StatusCode: 400}
	}
	vis := 30
	if in.VisibilityTimeout != nil {
		vis = *in.VisibilityTimeout
	}
	if vis < 0 || vis > MaxVisibilityTimeoutSecs {
		return nil, &BridgeError{Code: "InvalidParameterValue", Message: "VisibilityTimeout must be between 0 and 43200.", StatusCode: 400}
	}
	if in.WaitTimeSeconds < 0 || in.WaitTimeSeconds > MaxWaitTimeSeconds {
		return nil, &BridgeError{Code: "InvalidParameterValue", Message: "WaitTimeSeconds must be between 0 and 20.", StatusCode: 400}
	}

	qName := extractQueueName(in.QueueURL)
	subPath := c.subscriptionPath(qName)
	ctxWithMeta, _ := c.withAuditMetadata(ctx, "sqs.ReceiveMessage")
	pulled, err := c.transport.Pull(ctxWithMeta, subPath, int32(maxMsgs))
	if err != nil {
		return nil, MapPubSubError(err, false)
	}

	wantSys := containsAny(in.AttributeNames, "All", "ApproximateReceiveCount")
	out := make([]ReceivedMessage, 0, len(pulled))
	for i, rm := range pulled {
		body := string(rm.Data)
		userAttrs := decodeAttributes(rm.Attributes, in.MessageAttributeNames)
		rh := c.codec.Encode(ReceiptPayload{
			SubShortID:     qName,
			LeaseUUID:      fmt.Sprintf("lease-%d-%d", time.Now().UnixNano(), i),
			ExpiresEpochMs: time.Now().Add(time.Duration(vis) * time.Second).UnixMilli(),
			AckID:          rm.AckID,
		})
		if vis != 30 {
			sec := vis
			if sec > 600 {
				sec = 600
			}
			if modErr := c.transport.ModifyAckDeadline(ctxWithMeta, subPath, []string{rm.AckID}, int32(sec)); modErr != nil {
				return nil, MapPubSubError(modErr, false)
			}
		}
		var sysAttrs map[string]string
		if wantSys {
			attempt := rm.DeliveryAttempt
			if attempt < 1 {
				attempt = 1
			}
			sysAttrs = map[string]string{
				"ApproximateReceiveCount": strconv.FormatInt(int64(attempt), 10),
			}
			if sub := core.ExtractPubSubActorSubject(rm.Attributes); sub != "" {
				sysAttrs["AWSTraceHeader"] = sub
			}
		}
		out = append(out, ReceivedMessage{
			MessageID:              rm.MessageID,
			ReceiptHandle:          rh,
			Body:                   body,
			MD5OfBody:              MD5OfMessageBody(body),
			MessageAttributes:      userAttrs,
			MD5OfMessageAttributes: MD5OfMessageAttributes(userAttrs),
			Attributes:             sysAttrs,
		})
	}
	return out, nil
}

func (c *SQSClient) DeleteMessage(ctx context.Context, queueURL, receiptHandle string) error {
	qName := extractQueueName(queueURL)
	p, err := c.codec.Decode(receiptHandle, qName)
	if err != nil {
		return err
	}
	ctxWithMeta, _ := c.withAuditMetadata(ctx, "sqs.DeleteMessage")
	if err := c.transport.Acknowledge(ctxWithMeta, c.subscriptionPath(qName), []string{p.AckID}); err != nil {
		return MapPubSubError(err, false)
	}
	return nil
}

func (c *SQSClient) ChangeMessageVisibility(ctx context.Context, queueURL, receiptHandle string, visSecs int) error {
	if visSecs < 0 || visSecs > MaxVisibilityTimeoutSecs {
		return &BridgeError{Code: "InvalidParameterValue", Message: "VisibilityTimeout must be between 0 and 43200.", StatusCode: 400}
	}
	qName := extractQueueName(queueURL)
	p, err := c.codec.Decode(receiptHandle, qName)
	if err != nil {
		return err
	}
	sec := visSecs
	if sec > 600 {
		sec = 600
	}
	ctxWithMeta, _ := c.withAuditMetadata(ctx, "sqs.ChangeMessageVisibility")
	if err := c.transport.ModifyAckDeadline(ctxWithMeta, c.subscriptionPath(qName), []string{p.AckID}, int32(sec)); err != nil {
		return MapPubSubError(err, false)
	}
	return nil
}

func (c *SQSClient) PurgeQueue(queueURL string) error {
	qName := extractQueueName(queueURL)
	now := time.Now()
	c.purgeMu.Lock()
	defer c.purgeMu.Unlock()
	if last, ok := c.purgeAt[qName]; ok && now.Sub(last) < PurgeCooldown {
		return &BridgeError{
			Code:       "AWS.SimpleQueueService.PurgeQueueInProgress",
			Message:    "Only one PurgeQueue operation is allowed every 60 seconds.",
			StatusCode: 403,
		}
	}
	c.purgeAt[qName] = now
	return nil
}

func (c *SQSClient) withAuditMetadata(ctx context.Context, srcOp string) (context.Context, core.AuditHeaders) {
	if ctx == nil {
		ctx = context.Background()
	}
	headers := c.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: srcOp})
	if headers.RequestReason != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, core.MetadataRequestReason, headers.RequestReason)
	}
	return ctx, headers
}

func (c *SQSClient) stampAuditAttributes(ctx context.Context, attrs map[string]string, headers core.AuditHeaders) map[string]string {
	if actor, ok := c.EffectiveAuditActor(ctx); ok && strings.TrimSpace(actor.Actor) != "" {
		return core.InjectPubSubAuditAttributes(attrs, actor.Actor)
	}
	for k, v := range headers.PubSubAttributes {
		attrs[k] = v
	}
	return attrs
}

func (c *SQSClient) topicPath(queueName string) string {
	return "projects/" + c.projectID + "/topics/sqs-" + strings.ReplaceAll(queueName, ".", "-")
}

func (c *SQSClient) subscriptionPath(queueName string) string {
	return "projects/" + c.projectID + "/subscriptions/sqs-" + strings.ReplaceAll(queueName, ".", "-")
}

type SNSClient struct {
	*core.BridgeClient[*pubsub.Client]
	projectID  string
	transport  PubSubTransport
	ownsClient bool
}

func NewSNSClient(ctx context.Context, opts ClientOptions) (*SNSClient, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	proj := opts.ProjectID
	if proj == "" {
		proj = "local-project"
	}
	ps := opts.PubSubClient
	owns := false
	if ps == nil {
		var err error
		ps, err = newOfflinePubSubClient(ctx, proj, opts.ClientOptions)
		if err != nil {
			return nil, fmt.Errorf("awssqssns: create offline pubsub client: %w", err)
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
	return &SNSClient{
		BridgeClient: bc,
		projectID:    proj,
		transport:    tr,
		ownsClient:   owns,
	}, nil
}

func (c *SNSClient) Close() error {
	if c.ownsClient && c.Native() != nil {
		return c.Native().Close()
	}
	return nil
}

func (c *SNSClient) ForAuditActor(actor core.AuditActor) *SNSClient {
	return &SNSClient{
		BridgeClient: c.BridgeClient.WithBoundAuditActor(actor),
		projectID:    c.projectID,
		transport:    c.transport,
		ownsClient:   false,
	}
}

func (c *SNSClient) WithAuditActor(actor core.AuditActor) *SNSClient {
	return c.ForAuditActor(actor)
}

func (c *SNSClient) Publish(ctx context.Context, topicARN, message, subject string, messageAttrs map[string]MessageAttributeValue, messageGroupID string) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	topicName := extractTopicName(topicARN)
	if topicName == "" {
		return "", &BridgeError{Code: "InvalidParameterValue", Message: "TopicArn is required.", StatusCode: 400}
	}
	attrs := encodeAttributes(messageAttrs)
	if subject != "" {
		attrs["Subject"] = subject
	}
	headers := c.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "sns.Publish"})
	if headers.RequestReason != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, core.MetadataRequestReason, headers.RequestReason)
	}
	if actor, ok := c.EffectiveAuditActor(ctx); ok && strings.TrimSpace(actor.Actor) != "" {
		attrs = core.InjectPubSubAuditAttributes(attrs, actor.Actor)
	} else {
		for k, v := range headers.PubSubAttributes {
			attrs[k] = v
		}
	}

	id, err := c.transport.Publish(ctx, "projects/"+c.projectID+"/topics/sns-"+strings.ReplaceAll(topicName, ".", "-"), []byte(message), attrs, messageGroupID)
	if err != nil {
		return "", MapPubSubError(err, true)
	}
	return id, nil
}

func extractQueueName(queueURLOrName string) string {
	trimmed := strings.TrimRight(strings.TrimSpace(queueURLOrName), "/")
	if idx := strings.LastIndexByte(trimmed, '/'); idx >= 0 {
		return trimmed[idx+1:]
	}
	return trimmed
}

func extractTopicName(arnOrName string) string {
	trimmed := strings.TrimSpace(arnOrName)
	if idx := strings.LastIndexByte(trimmed, ':'); idx >= 0 {
		return trimmed[idx+1:]
	}
	if idx := strings.LastIndexByte(trimmed, '/'); idx >= 0 {
		return trimmed[idx+1:]
	}
	return trimmed
}

func encodeAttributes(attrs map[string]MessageAttributeValue) map[string]string {
	out := make(map[string]string, len(attrs)*2)
	for k, v := range attrs {
		if IsInternalSQSAttribute(k) {
			continue
		}
		dt := v.DataType
		if dt == "" {
			dt = "String"
		}
		out["_t."+k] = dt
		if strings.HasPrefix(dt, "Binary") {
			out[k] = base64.StdEncoding.EncodeToString(v.BinaryValue)
		} else {
			out[k] = v.StringValue
		}
	}
	return out
}

func decodeAttributes(attrs map[string]string, requestedNames []string) map[string]MessageAttributeValue {
	if len(attrs) == 0 {
		return nil
	}
	decoded := make(map[string]MessageAttributeValue)
	for k, v := range attrs {
		if IsInternalSQSAttribute(k) {
			continue
		}
		dt := attrs["_t."+k]
		if dt == "" {
			dt = "String"
		}
		if strings.HasPrefix(dt, "Binary") {
			b, _ := base64.StdEncoding.DecodeString(v)
			decoded[k] = MessageAttributeValue{DataType: dt, BinaryValue: b}
		} else {
			decoded[k] = MessageAttributeValue{DataType: dt, StringValue: v}
		}
	}
	if len(decoded) == 0 {
		return nil
	}
	if len(requestedNames) == 0 || containsAny(requestedNames, "All", ".*") {
		return decoded
	}
	filtered := make(map[string]MessageAttributeValue)
	for k, v := range decoded {
		for _, p := range requestedNames {
			if p == k || (strings.HasSuffix(p, ".*") && strings.HasPrefix(k, strings.TrimSuffix(p, ".*"))) {
				filtered[k] = v
				break
			}
		}
	}
	if len(filtered) == 0 {
		return nil
	}
	return filtered
}

func attrByteSize(attrs map[string]MessageAttributeValue) int {
	total := 0
	for k, v := range attrs {
		dt := v.DataType
		if dt == "" {
			dt = "String"
		}
		total += len(k) + len(dt)
		if strings.HasPrefix(dt, "Binary") {
			total += len(v.BinaryValue)
		} else {
			total += len(v.StringValue)
		}
	}
	return total
}

func containsAny(list []string, targets ...string) bool {
	for _, s := range list {
		for _, t := range targets {
			if s == t {
				return true
			}
		}
	}
	return false
}

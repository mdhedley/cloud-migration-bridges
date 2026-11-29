package azeventgrid

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	publishing "cloud.google.com/go/eventarc/publishing/apiv1"
	"cloud.google.com/go/eventarc/publishing/apiv1/publishingpb"
	pubsub "cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"github.com/google/uuid"
	"github.com/mdhedley/gcp-migration-bridges/sdks/go/core"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

const (
	MaxEventBytes               = 1_048_576
	MaxLockTokensPerOp          = 100
	MaxPubSubAckDeadlineSeconds = 600
	DefaultLockDurationSeconds  = 60
)

type EventGridEvent struct {
	ID          string `json:"id,omitempty"`
	Topic       string `json:"topic,omitempty"`
	Subject     string `json:"subject"`
	EventType   string `json:"eventType"`
	EventTime   string `json:"eventTime,omitempty"`
	Data        any    `json:"data"`
	DataVersion string `json:"dataVersion"`
}

type CloudEvent struct {
	SpecVersion     string         `json:"specversion,omitempty"`
	ID              string         `json:"id,omitempty"`
	Source          string         `json:"source"`
	Type            string         `json:"type"`
	Subject         string         `json:"subject,omitempty"`
	Time            string         `json:"time,omitempty"`
	DataContentType string         `json:"datacontenttype,omitempty"`
	Data            any            `json:"data,omitempty"`
	Extensions      map[string]any `json:"-"`
}

type BrokerProperties struct {
	LockToken     string `json:"lockToken"`
	DeliveryCount int    `json:"deliveryCount"`
}

type ReceiveDetail struct {
	BrokerProperties BrokerProperties `json:"brokerProperties"`
	Event            CloudEvent       `json:"event"`
}

type ReceiveResponse struct {
	Value []ReceiveDetail `json:"value"`
}

type LockTokenError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type FailedLockToken struct {
	LockToken string         `json:"lockToken"`
	Error     LockTokenError `json:"error"`
}

type SettlementResponse struct {
	SucceededLockTokens []string          `json:"succeededLockTokens"`
	FailedLockTokens    []FailedLockToken `json:"failedLockTokens"`
}

// EventarcTransport abstracts Eventarc Publishing calls for testing or custom gRPC wiring.
type EventarcTransport interface {
	PublishJSON(ctx context.Context, messageBusPath, jsonCloudEvent string) error
}

type gcpEventarcTransport struct {
	client *publishing.PublisherClient
}

func (t *gcpEventarcTransport) PublishJSON(ctx context.Context, messageBusPath, jsonCloudEvent string) error {
	_, err := t.client.Publish(ctx, &publishingpb.PublishRequest{
		MessageBus: messageBusPath,
		Format: &publishingpb.PublishRequest_JsonMessage{
			JsonMessage: jsonCloudEvent,
		},
	})
	return err
}

type PulledMessage struct {
	AckID           string
	MessageID       string
	Data            []byte
	Attributes      map[string]string
	DeliveryAttempt int32
}

// NamespaceTransport abstracts Cloud Pub/Sub calls for testing or direct gRPC.
type NamespaceTransport interface {
	Publish(ctx context.Context, topicPath string, data []byte, attrs map[string]string) (string, error)
	Pull(ctx context.Context, subPath string, maxEvents int32) ([]PulledMessage, error)
	Acknowledge(ctx context.Context, subPath string, ackIDs []string) error
	ModifyAckDeadline(ctx context.Context, subPath string, ackIDs []string, seconds int32) error
}

type gcpNamespaceTransport struct {
	client *pubsub.Client
}

func (t *gcpNamespaceTransport) Publish(ctx context.Context, topicPath string, data []byte, attrs map[string]string) (string, error) {
	resp, err := t.client.TopicAdminClient.Publish(ctx, &pubsubpb.PublishRequest{
		Topic: topicPath,
		Messages: []*pubsubpb.PubsubMessage{
			{
				Data:       data,
				Attributes: attrs,
			},
		},
	})
	if err != nil {
		return "", err
	}
	if len(resp.GetMessageIds()) > 0 {
		return resp.MessageIds[0], nil
	}
	return "", nil
}

func (t *gcpNamespaceTransport) Pull(ctx context.Context, subPath string, maxEvents int32) ([]PulledMessage, error) {
	resp, err := t.client.SubscriptionAdminClient.Pull(ctx, &pubsubpb.PullRequest{
		Subscription: subPath,
		MaxMessages:  maxEvents,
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
			DeliveryAttempt: rm.DeliveryAttempt,
		})
	}
	return out, nil
}

func (t *gcpNamespaceTransport) Acknowledge(ctx context.Context, subPath string, ackIDs []string) error {
	return t.client.SubscriptionAdminClient.Acknowledge(ctx, &pubsubpb.AcknowledgeRequest{
		Subscription: subPath,
		AckIds:       ackIDs,
	})
}

func (t *gcpNamespaceTransport) ModifyAckDeadline(ctx context.Context, subPath string, ackIDs []string, seconds int32) error {
	return t.client.SubscriptionAdminClient.ModifyAckDeadline(ctx, &pubsubpb.ModifyAckDeadlineRequest{
		Subscription:       subPath,
		AckIds:             ackIDs,
		AckDeadlineSeconds: seconds,
	})
}

// PublisherConfig configures NewPublisherClient.
type PublisherConfig struct {
	ProjectID         string
	Location          string
	TopicName         string
	MessageBus        string
	SchemaMode        core.SchemaMode
	BoundAuditActor   *core.AuditActor
	EventarcClient    *publishing.PublisherClient
	EventarcTransport EventarcTransport
	ClientOptions     []option.ClientOption
}

// PublisherClient mirrors Azure Event Grid Custom Topic / Domain publisher over Eventarc Publishing.
type PublisherClient struct {
	*core.BridgeClient[*publishing.PublisherClient]
	projectID  string
	location   string
	topicName  string
	messageBus string
	transport  EventarcTransport
	ownsClient bool
	closeOnce  sync.Once
	closeErr   error
}

func newOfflineEventarcClient(ctx context.Context, copts []option.ClientOption) (*publishing.PublisherClient, error) {
	if len(copts) == 0 {
		copts = []option.ClientOption{
			option.WithoutAuthentication(),
			option.WithEndpoint("127.0.0.1:1"),
			option.WithGRPCDialOption(grpc.WithTransportCredentials(insecure.NewCredentials())),
		}
	}
	return publishing.NewPublisherClient(ctx, copts...)
}

func NewPublisherClient(ctx context.Context, cfg PublisherConfig) (*PublisherClient, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	proj := defaultStr(cfg.ProjectID, "gcp-migration-bridges")
	loc := defaultStr(cfg.Location, "us-central1")
	topic := defaultStr(cfg.TopicName, "orders-topic")
	bus := defaultStr(cfg.MessageBus, "eg-"+sanitizeID(topic))

	ea := cfg.EventarcClient
	owns := false
	if ea == nil {
		var err error
		ea, err = newOfflineEventarcClient(ctx, cfg.ClientOptions)
		if err != nil {
			return nil, fmt.Errorf("azeventgrid: init eventarc publisher: %w", err)
		}
		owns = true
	}

	var coreOpts []core.ClientOption
	if cfg.SchemaMode != "" {
		coreOpts = append(coreOpts, core.WithSchemaMode(cfg.SchemaMode))
	}
	if cfg.BoundAuditActor != nil {
		coreOpts = append(coreOpts, core.WithBoundAuditActor(*cfg.BoundAuditActor))
	}
	bc, err := core.NewBridgeClient(ea, coreOpts...)
	if err != nil {
		if owns {
			_ = ea.Close()
		}
		return nil, err
	}

	tr := cfg.EventarcTransport
	if tr == nil {
		tr = &gcpEventarcTransport{client: ea}
	}

	return &PublisherClient{
		BridgeClient: bc,
		projectID:    proj,
		location:     loc,
		topicName:    topic,
		messageBus:   bus,
		transport:    tr,
		ownsClient:   owns,
	}, nil
}

func (c *PublisherClient) MessageBusPath() string {
	return fmt.Sprintf("projects/%s/locations/%s/messageBuses/%s", c.projectID, c.location, c.messageBus)
}

func (c *PublisherClient) ForAuditActor(actor core.AuditActor) *PublisherClient {
	return &PublisherClient{
		BridgeClient: c.BridgeClient.WithBoundAuditActor(actor),
		projectID:    c.projectID,
		location:     c.location,
		topicName:    c.topicName,
		messageBus:   c.messageBus,
		transport:    c.transport,
		ownsClient:   false,
	}
}

func (c *PublisherClient) WithAuditActor(actor core.AuditActor) *PublisherClient {
	return c.ForAuditActor(actor)
}

func (c *PublisherClient) Close() error {
	if c == nil || !c.ownsClient || c.Native() == nil {
		return nil
	}
	c.closeOnce.Do(func() {
		c.closeErr = c.Native().Close()
	})
	return c.closeErr
}

func (c *PublisherClient) PublishEvents(ctx context.Context, events []EventGridEvent) error {
	if len(events) == 0 {
		return validationErr("events batch must not be empty")
	}
	actor := ""
	if eff, ok := c.EffectiveAuditActor(ctx); ok {
		actor = eff.Actor
	}
	normalized := make([]map[string]any, 0, len(events))
	for _, ev := range events {
		if strings.TrimSpace(ev.EventType) == "" || strings.TrimSpace(ev.Subject) == "" || strings.TrimSpace(ev.DataVersion) == "" {
			return validationErr("EventGridEvent requires EventType, Subject, and DataVersion")
		}
		id := defaultStr(ev.ID, uuid.NewString())
		evTime := defaultStr(ev.EventTime, time.Now().UTC().Format(time.RFC3339Nano))
		domTopic := extractDomainTopic(ev.Topic)
		src := "/topics/" + c.topicName
		if domTopic != "" {
			src = src + "/topics/" + domTopic
		}
		payload := ev.Data
		if c.SchemaMode() == core.StrictEnvelope {
			payload = map[string]any{
				"schema": "gcp-bridge.eventgrid.v1",
				"format": "EventGridEvent",
				"raw":    ev,
			}
		}
		ce := map[string]any{
			"specversion":     "1.0",
			"id":              id,
			"source":          src,
			"type":            ev.EventType,
			"subject":         ev.Subject,
			"time":            evTime,
			"datacontenttype": "application/json",
			"egdataversion":   ev.DataVersion,
			"data":            payload,
		}
		if domTopic != "" {
			ce["egdomaintopic"] = domTopic
		}
		if actor != "" {
			ce["actorsubject"] = actor
		}
		normalized = append(normalized, ce)
	}
	return c.publishBatch(ctx, "Publish", normalized)
}

func (c *PublisherClient) PublishCloudEvents(ctx context.Context, events []CloudEvent) error {
	if len(events) == 0 {
		return validationErr("events batch must not be empty")
	}
	actor := ""
	if eff, ok := c.EffectiveAuditActor(ctx); ok {
		actor = eff.Actor
	}
	normalized := make([]map[string]any, 0, len(events))
	for _, ev := range events {
		if strings.TrimSpace(ev.Source) == "" || strings.TrimSpace(ev.Type) == "" {
			return validationErr("CloudEvent requires Source and Type")
		}
		ce := make(map[string]any, 8+len(ev.Extensions))
		for k, v := range ev.Extensions {
			ce[k] = v
		}
		ce["specversion"] = "1.0"
		ce["id"] = defaultStr(ev.ID, uuid.NewString())
		ce["source"] = ev.Source
		ce["type"] = ev.Type
		if ev.Subject != "" {
			ce["subject"] = ev.Subject
		}
		ce["time"] = defaultStr(ev.Time, time.Now().UTC().Format(time.RFC3339Nano))
		ce["datacontenttype"] = defaultStr(ev.DataContentType, "application/json")
		if ev.Data != nil {
			ce["data"] = ev.Data
		}
		if actor != "" && ce["actorsubject"] == nil {
			ce["actorsubject"] = actor
		}
		normalized = append(normalized, ce)
	}
	return c.publishBatch(ctx, "Publish", normalized)
}

func (c *PublisherClient) publishBatch(ctx context.Context, op string, normalized []map[string]any) error {
	batchBytes, err := json.Marshal(normalized)
	if err != nil {
		return err
	}
	if len(batchBytes) > MaxEventBytes {
		return payloadTooLargeErr(fmt.Sprintf("event batch size %d exceeds %d bytes", len(batchBytes), MaxEventBytes))
	}
	headers := c.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "eventgrid." + op})
	mdPairs := headers.ToGRPCMetadata(false)
	if len(mdPairs) > 0 {
		md := metadata.New(mdPairs)
		ctx = metadata.NewOutgoingContext(ctx, md)
	}
	for _, ce := range normalized {
		raw, err := json.Marshal(ce)
		if err != nil {
			return err
		}
		if err := c.transport.PublishJSON(ctx, c.MessageBusPath(), string(raw)); err != nil {
			return mapGCPError(err)
		}
	}
	return nil
}

// NamespaceConfig configures NewNamespaceClient.
type NamespaceConfig struct {
	ProjectID          string
	TopicName          string
	SubscriptionName   string
	SchemaMode         core.SchemaMode
	BoundAuditActor    *core.AuditActor
	PubSubClient       *pubsub.Client
	NamespaceTransport NamespaceTransport
	ClientOptions      []option.ClientOption
}

type lockEntry struct {
	subPath string
	ackID   string
	rawJSON []byte
	attrs   map[string]string
}

// NamespaceClient mirrors Event Grid Namespaces 2024-06-01 Pull Delivery over Cloud Pub/Sub.
type NamespaceClient struct {
	*core.BridgeClient[*pubsub.Client]
	projectID        string
	topicName        string
	subscriptionName string
	transport        NamespaceTransport
	ownsClient       bool
	mu               *sync.Mutex
	locks            map[string]lockEntry
	closeOnce        sync.Once
	closeErr         error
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

func NewNamespaceClient(ctx context.Context, cfg NamespaceConfig) (*NamespaceClient, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	proj := defaultStr(cfg.ProjectID, "gcp-migration-bridges")
	topic := defaultStr(cfg.TopicName, "orders-ns")
	sub := defaultStr(cfg.SubscriptionName, "orders-pull-sub")

	ps := cfg.PubSubClient
	owns := false
	if ps == nil {
		var err error
		ps, err = newOfflinePubSubClient(ctx, proj, cfg.ClientOptions)
		if err != nil {
			return nil, fmt.Errorf("azeventgrid: init offline pubsub client: %w", err)
		}
		owns = true
	}

	var coreOpts []core.ClientOption
	if cfg.SchemaMode != "" {
		coreOpts = append(coreOpts, core.WithSchemaMode(cfg.SchemaMode))
	}
	if cfg.BoundAuditActor != nil {
		coreOpts = append(coreOpts, core.WithBoundAuditActor(*cfg.BoundAuditActor))
	}
	bc, err := core.NewBridgeClient(ps, coreOpts...)
	if err != nil {
		if owns {
			_ = ps.Close()
		}
		return nil, err
	}

	tr := cfg.NamespaceTransport
	if tr == nil {
		tr = &gcpNamespaceTransport{client: ps}
	}

	return &NamespaceClient{
		BridgeClient:     bc,
		projectID:        proj,
		topicName:        topic,
		subscriptionName: sub,
		transport:        tr,
		ownsClient:       owns,
		mu:               &sync.Mutex{},
		locks:            make(map[string]lockEntry),
	}, nil
}

func (c *NamespaceClient) TopicPath() string {
	return fmt.Sprintf("projects/%s/topics/eg-%s", c.projectID, sanitizeID(c.topicName))
}

func (c *NamespaceClient) SubscriptionPath() string {
	return fmt.Sprintf("projects/%s/subscriptions/eg-%s--%s", c.projectID, sanitizeID(c.topicName), sanitizeID(c.subscriptionName))
}

func (c *NamespaceClient) DLQTopicPath() string {
	return fmt.Sprintf("projects/%s/topics/eg-%s--%s-dlq", c.projectID, sanitizeID(c.topicName), sanitizeID(c.subscriptionName))
}

func (c *NamespaceClient) ForAuditActor(actor core.AuditActor) *NamespaceClient {
	return &NamespaceClient{
		BridgeClient:     c.BridgeClient.WithBoundAuditActor(actor),
		projectID:        c.projectID,
		topicName:        c.topicName,
		subscriptionName: c.subscriptionName,
		transport:        c.transport,
		ownsClient:       false,
		mu:               c.mu,
		locks:            c.locks,
	}
}

func (c *NamespaceClient) WithAuditActor(actor core.AuditActor) *NamespaceClient {
	return c.ForAuditActor(actor)
}

func (c *NamespaceClient) Close() error {
	if c == nil || !c.ownsClient || c.Native() == nil {
		return nil
	}
	c.closeOnce.Do(func() {
		c.closeErr = c.Native().Close()
	})
	return c.closeErr
}

func (c *NamespaceClient) PublishCloudEvents(ctx context.Context, events []CloudEvent) ([]string, error) {
	if len(events) == 0 {
		return nil, validationErr("events batch must not be empty")
	}
	headers := c.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "eventgrid.PublishNamespaceEvents"})
	actor := ""
	if eff, ok := c.EffectiveAuditActor(ctx); ok {
		actor = eff.Actor
	}
	if mdPairs := headers.ToGRPCMetadata(false); len(mdPairs) > 0 {
		ctx = metadata.NewOutgoingContext(ctx, metadata.New(mdPairs))
	}

	normalized := make([]map[string]any, 0, len(events))
	for _, ev := range events {
		if strings.TrimSpace(ev.Source) == "" || strings.TrimSpace(ev.Type) == "" {
			return nil, validationErr("CloudEvent requires Source and Type")
		}
		ce := make(map[string]any, 8+len(ev.Extensions))
		for k, v := range ev.Extensions {
			ce[k] = v
		}
		id := defaultStr(ev.ID, uuid.NewString())
		evTime := defaultStr(ev.Time, time.Now().UTC().Format(time.RFC3339Nano))
		ce["specversion"] = "1.0"
		ce["id"] = id
		ce["source"] = ev.Source
		ce["type"] = ev.Type
		if ev.Subject != "" {
			ce["subject"] = ev.Subject
		}
		ce["time"] = evTime
		ce["datacontenttype"] = defaultStr(ev.DataContentType, "application/json")
		if ev.Data != nil {
			ce["data"] = ev.Data
		}
		if actor != "" && ce["actorsubject"] == nil {
			ce["actorsubject"] = actor
		}
		normalized = append(normalized, ce)
	}
	batchBytes, err := json.Marshal(normalized)
	if err != nil {
		return nil, err
	}
	if len(batchBytes) > MaxEventBytes {
		return nil, payloadTooLargeErr(fmt.Sprintf("namespace CloudEvents batch size %d exceeds %d bytes", len(batchBytes), MaxEventBytes))
	}

	type msgItem struct {
		data  []byte
		attrs map[string]string
	}
	items := make([]msgItem, 0, len(normalized))
	for _, ce := range normalized {
		raw, err := json.Marshal(ce)
		if err != nil {
			return nil, err
		}
		attrs := map[string]string{
			"ce-specversion": "1.0",
			"ce-id":          fmt.Sprint(ce["id"]),
			"ce-source":      fmt.Sprint(ce["source"]),
			"ce-type":        fmt.Sprint(ce["type"]),
		}
		if subj, ok := ce["subject"].(string); ok && subj != "" {
			attrs["ce-subject"] = subj
		}
		if dt, ok := ce["egdomaintopic"].(string); ok && strings.TrimSpace(dt) != "" {
			attrs["egdomaintopic"] = dt
		}
		if actor != "" {
			attrs = core.InjectPubSubAuditAttributes(attrs, actor)
		} else if len(headers.PubSubAttributes) > 0 {
			for k, v := range headers.PubSubAttributes {
				attrs[k] = v
			}
		}
		items = append(items, msgItem{data: raw, attrs: attrs})
	}

	outIDs := make([]string, 0, len(items))
	for _, it := range items {
		mid, err := c.transport.Publish(ctx, c.TopicPath(), it.data, it.attrs)
		if err != nil {
			return nil, mapGCPError(err)
		}
		outIDs = append(outIDs, mid)
	}
	return outIDs, nil
}

func (c *NamespaceClient) ReceiveCloudEvents(ctx context.Context, maxEvents int32) (ReceiveResponse, error) {
	if maxEvents < 1 || maxEvents > 100 {
		return ReceiveResponse{}, validationErr("maxEvents must be between 1 and 100")
	}
	headers := c.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "eventgrid.ReceiveCloudEvents"})
	if mdPairs := headers.ToGRPCMetadata(false); len(mdPairs) > 0 {
		ctx = metadata.NewOutgoingContext(ctx, metadata.New(mdPairs))
	}
	pulled, err := c.transport.Pull(ctx, c.SubscriptionPath(), maxEvents)
	if err != nil {
		return ReceiveResponse{}, mapGCPError(err)
	}

	details := make([]ReceiveDetail, 0, len(pulled))
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, pm := range pulled {
		var ce CloudEvent
		_ = json.Unmarshal(pm.Data, &ce)
		if ce.SpecVersion == "" {
			ce.SpecVersion = "1.0"
		}
		if ce.ID == "" {
			ce.ID = defaultStr(pm.Attributes["ce-id"], pm.MessageID)
		}
		if ce.Source == "" {
			ce.Source = defaultStr(pm.Attributes["ce-source"], "/pubsub")
		}
		if ce.Type == "" {
			ce.Type = defaultStr(pm.Attributes["ce-type"], "com.google.cloud.pubsub")
		}
		tok := encodeEgV1Token(c.SubscriptionPath(), pm.AckID)
		c.locks[tok] = lockEntry{
			subPath: c.SubscriptionPath(),
			ackID:   pm.AckID,
			rawJSON: pm.Data,
			attrs:   pm.Attributes,
		}
		attempt := int(pm.DeliveryAttempt)
		if attempt < 1 {
			attempt = 1
		}
		details = append(details, ReceiveDetail{
			BrokerProperties: BrokerProperties{LockToken: tok, DeliveryCount: attempt},
			Event:            ce,
		})
	}
	return ReceiveResponse{Value: details}, nil
}

func (c *NamespaceClient) AcknowledgeCloudEvents(ctx context.Context, lockTokens []string) (SettlementResponse, error) {
	return c.settle(ctx, "AcknowledgeCloudEvents", lockTokens, "ack", 0)
}

func (c *NamespaceClient) ReleaseCloudEvents(ctx context.Context, lockTokens []string, delaySeconds int32) (SettlementResponse, error) {
	if delaySeconds != 0 && delaySeconds != 10 && delaySeconds != 60 && delaySeconds != 600 && delaySeconds != 3600 {
		return SettlementResponse{}, validationErr("releaseDelayInSeconds must be 0, 10, 60, 600, or 3600")
	}
	return c.settle(ctx, "ReleaseCloudEvents", lockTokens, "release", delaySeconds)
}

func (c *NamespaceClient) RejectCloudEvents(ctx context.Context, lockTokens []string) (SettlementResponse, error) {
	return c.settle(ctx, "RejectCloudEvents", lockTokens, "reject", 0)
}

func (c *NamespaceClient) RenewCloudEventLocks(ctx context.Context, lockTokens []string) (SettlementResponse, error) {
	return c.settle(ctx, "RenewCloudEventLocks", lockTokens, "renew", 0)
}

func (c *NamespaceClient) settle(ctx context.Context, op string, lockTokens []string, mode string, delay int32) (SettlementResponse, error) {
	if len(lockTokens) == 0 {
		return SettlementResponse{}, validationErr("lockTokens must contain at least one token")
	}
	if len(lockTokens) > MaxLockTokensPerOp {
		return SettlementResponse{}, validationErr("at most 100 lockTokens may be settled per call")
	}
	headers := c.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "eventgrid." + op})
	if mdPairs := headers.ToGRPCMetadata(false); len(mdPairs) > 0 {
		ctx = metadata.NewOutgoingContext(ctx, metadata.New(mdPairs))
	}

	res := SettlementResponse{
		SucceededLockTokens: []string{},
		FailedLockTokens:    []FailedLockToken{},
	}
	for _, tok := range lockTokens {
		c.mu.Lock()
		entry, ok := c.locks[tok]
		c.mu.Unlock()

		if !ok || entry.subPath != c.SubscriptionPath() {
			res.FailedLockTokens = append(res.FailedLockTokens, FailedLockToken{
				LockToken: tok,
				Error:     LockTokenError{Code: "TokenLost", Message: "Lock token has expired or is invalid."},
			})
			continue
		}

		var err error
		switch mode {
		case "ack":
			err = c.transport.Acknowledge(ctx, c.SubscriptionPath(), []string{entry.ackID})
		case "release":
			d := delay
			if d > MaxPubSubAckDeadlineSeconds {
				d = MaxPubSubAckDeadlineSeconds
			}
			err = c.transport.ModifyAckDeadline(ctx, c.SubscriptionPath(), []string{entry.ackID}, d)
		case "renew":
			err = c.transport.ModifyAckDeadline(ctx, c.SubscriptionPath(), []string{entry.ackID}, DefaultLockDurationSeconds)
		case "reject":
			dlqAttrs := make(map[string]string, len(entry.attrs)+1)
			for k, v := range entry.attrs {
				dlqAttrs[k] = v
			}
			dlqAttrs["_eg_rejected"] = "true"
			if _, pubErr := c.transport.Publish(ctx, c.DLQTopicPath(), entry.rawJSON, dlqAttrs); pubErr != nil {
				err = pubErr
			} else {
				err = c.transport.Acknowledge(ctx, c.SubscriptionPath(), []string{entry.ackID})
			}
		}
		if err != nil {
			mapped := mapGCPError(err)
			code := "InternalServerError"
			if egErr, ok := mapped.(*Error); ok {
				code = egErr.Code
			}
			if code == "ResourceNotFound" || code == "BadRequest" || code == "TokenLost" {
				c.mu.Lock()
				delete(c.locks, tok)
				c.mu.Unlock()
			}
			res.FailedLockTokens = append(res.FailedLockTokens, FailedLockToken{
				LockToken: tok,
				Error:     LockTokenError{Code: code, Message: mapped.Error()},
			})
			continue
		}
		if mode != "renew" {
			c.mu.Lock()
			delete(c.locks, tok)
			c.mu.Unlock()
		}
		res.SucceededLockTokens = append(res.SucceededLockTokens, tok)
	}
	return res, nil
}

func encodeEgV1Token(subPath, ackID string) string {
	raw := subPath + "\x00" + ackID + "\x00" + uuid.NewString()
	return "EgV1." + base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func sanitizeID(name string) string {
	r := strings.NewReplacer(".", "-", "_", "-", "/", "-", "$", "-", ":", "-")
	return strings.Trim(r.Replace(strings.ToLower(strings.TrimSpace(name))), "-")
}

func extractDomainTopic(rawTopic string) string {
	t := strings.TrimSpace(rawTopic)
	if t == "" {
		return ""
	}
	lower := strings.ToLower(t)
	if idx := strings.LastIndex(lower, "/topics/"); idx >= 0 {
		rest := strings.Trim(t[idx+len("/topics/"):], "/")
		if rest != "" {
			return rest
		}
	}
	return strings.Trim(t, "/")
}

func defaultStr(val, fallback string) string {
	if strings.TrimSpace(val) != "" {
		return val
	}
	return fallback
}

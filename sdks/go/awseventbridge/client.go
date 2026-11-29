package awseventbridge

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"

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
	MaxPutEventsEntries = 10
	MaxPutEventsBytes   = 262144
)

type PublishTransport interface {
	Publish(ctx context.Context, topicPath string, data []byte, attrs map[string]string) (string, error)
	TopicExists(ctx context.Context, topicPath string) (bool, error)
}

type gcpPubSubTransport struct {
	client *pubsub.Client
}

func (t *gcpPubSubTransport) Publish(ctx context.Context, topicPath string, data []byte, attrs map[string]string) (string, error) {
	pub := t.client.Publisher(topicPath)
	defer pub.Stop()
	res := pub.Publish(ctx, &pubsub.Message{
		Data:       data,
		Attributes: attrs,
	})
	return res.Get(ctx)
}

func (t *gcpPubSubTransport) TopicExists(ctx context.Context, topicPath string) (bool, error) {
	_, err := t.client.TopicAdminClient.GetTopic(ctx, &pubsubpb.GetTopicRequest{Topic: topicPath})
	if err != nil {
		return false, err
	}
	return true, nil
}

type ClientOptions struct {
	ProjectID       string
	AWSRegion       string
	AWSAccountID    string
	TopicPrefix     string
	SchemaMode      core.SchemaMode
	BoundAuditActor *core.AuditActor
	PubSubClient    *pubsub.Client
	Transport       PublishTransport
	ClientOptions   []option.ClientOption
}

type PutEventsRequestEntry struct {
	Time         *time.Time
	Source       string
	Resources    []string
	DetailType   string
	Detail       string
	EventBusName string
	TraceHeader  string
}

type PutEventsResultEntry struct {
	EventID      string
	ErrorCode    string
	ErrorMessage string
}

type PutEventsOutput struct {
	FailedEntryCount int
	Entries          []PutEventsResultEntry
}

type EventBusSummary struct {
	Name string
	Arn  string
}

type Client struct {
	*core.BridgeClient[*pubsub.Client]
	projectID    string
	awsRegion    string
	awsAccountID string
	topicPrefix  string
	transport    PublishTransport
	ownsClient   bool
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

func NewClient(ctx context.Context, opts ClientOptions) (*Client, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	proj := opts.ProjectID
	if proj == "" {
		proj = "gcp-migration-bridges"
	}
	awsRegion := opts.AWSRegion
	if awsRegion == "" {
		awsRegion = "us-east-1"
	}
	awsAcct := opts.AWSAccountID
	if awsAcct == "" {
		awsAcct = "000000000000"
	}
	prefix := opts.TopicPrefix
	if prefix == "" {
		prefix = "eb-"
	}

	ps := opts.PubSubClient
	owns := false
	if ps == nil {
		var err error
		ps, err = newOfflinePubSubClient(ctx, proj, opts.ClientOptions)
		if err != nil {
			return nil, fmt.Errorf("awseventbridge: create offline pubsub client: %w", err)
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
		awsRegion:    awsRegion,
		awsAccountID: awsAcct,
		topicPrefix:  prefix,
		transport:    tr,
		ownsClient:   owns,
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
		awsRegion:    c.awsRegion,
		awsAccountID: c.awsAccountID,
		topicPrefix:  c.topicPrefix,
		transport:    c.transport,
		ownsClient:   false,
	}
}

func (c *Client) WithAuditActor(actor core.AuditActor) *Client {
	return c.ForAuditActor(actor)
}

func EntryByteSize(entry PutEventsRequestEntry) int {
	size := 0
	if entry.Time != nil {
		size += 14
	}
	size += len(entry.Source) + len(entry.DetailType) + len(entry.Detail) + len(entry.TraceHeader)
	for _, r := range entry.Resources {
		size += len(r)
	}
	return size
}

func (c *Client) PutEvents(ctx context.Context, entries []PutEventsRequestEntry) (PutEventsOutput, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(entries) == 0 {
		return PutEventsOutput{}, &BridgeError{Code: "ValidationException", Message: "Entries must contain at least 1 entry.", StatusCode: 400}
	}
	if len(entries) > MaxPutEventsEntries {
		return PutEventsOutput{}, &BridgeError{Code: "ValidationException", Message: fmt.Sprintf("Entries must contain at most %d entries.", MaxPutEventsEntries), StatusCode: 400}
	}
	totalBytes := 0
	for _, e := range entries {
		totalBytes += EntryByteSize(e)
	}
	if totalBytes > MaxPutEventsBytes {
		return PutEventsOutput{}, &BridgeError{Code: "ValidationException", Message: "Total size of the entries in the request is over the limit.", StatusCode: 400}
	}

	ctxWithMeta, headers := c.withAuditMetadata(ctx, "events.PutEvents")
	now := time.Now().UTC()
	out := make([]PutEventsResultEntry, len(entries))
	failed := 0

	for i, entry := range entries {
		src := strings.TrimSpace(entry.Source)
		dt := strings.TrimSpace(entry.DetailType)
		if src == "" || dt == "" || strings.TrimSpace(entry.Detail) == "" {
			failed++
			out[i] = PutEventsResultEntry{
				ErrorCode:    "InvalidArgument",
				ErrorMessage: "Source, DetailType, and Detail are required.",
			}
			continue
		}
		detailObj, err := parseDetailObject(entry.Detail)
		if err != nil {
			failed++
			out[i] = PutEventsResultEntry{
				ErrorCode:    "MalformedDetail",
				ErrorMessage: "Detail is malformed: must be a valid JSON object.",
			}
			continue
		}

		evID := uuid.NewString()
		busName := normalizeBusName(entry.EventBusName)
		evTime := now
		if entry.Time != nil && !entry.Time.IsZero() {
			evTime = entry.Time.UTC()
		}
		resources := entry.Resources
		if resources == nil {
			resources = []string{}
		}

		attrs := map[string]string{
			"ce-specversion":     "1.0",
			"ce-id":              evID,
			"ce-source":          src,
			"ce-type":            normalizeCEType(src, dt),
			"ce-time":            evTime.Format(time.RFC3339Nano),
			"ce-datacontenttype": "application/json",
			"ebdetailtype":       dt,
		}
		if len(resources) > 0 {
			attrs["ce-subject"] = resources[0]
			if rb, err := json.Marshal(resources); err == nil {
				attrs["ebresources"] = string(rb)
			}
		}
		if tp := resolveTraceparent(entry.TraceHeader); tp != "" {
			attrs["traceparent"] = tp
		}
		if strings.TrimSpace(entry.TraceHeader) != "" {
			attrs["awstraceheader"] = strings.TrimSpace(entry.TraceHeader)
		}
		attrs = c.stampAuditAttributes(ctx, attrs, headers)

		var payload any = detailObj
		if c.SchemaMode() == core.StrictEnvelope {
			payload = map[string]any{
				"version":     "0",
				"id":          evID,
				"detail-type": dt,
				"source":      src,
				"account":     c.awsAccountID,
				"time":        evTime.Format(time.RFC3339),
				"region":      c.awsRegion,
				"resources":   resources,
				"detail":      detailObj,
			}
		}
		dataBytes, err := json.Marshal(payload)
		if err != nil {
			return PutEventsOutput{}, err
		}

		msgID, err := c.transport.Publish(ctxWithMeta, c.topicPath(busName), dataBytes, attrs)
		if err != nil {
			return PutEventsOutput{}, MapPubSubError(err)
		}
		out[i] = PutEventsResultEntry{EventID: msgID}
	}

	return PutEventsOutput{
		FailedEntryCount: failed,
		Entries:          out,
	}, nil
}

func (c *Client) TestEventPattern(eventPattern, eventJSON string) (bool, error) {
	return matchEventPattern(eventPattern, eventJSON)
}

func (c *Client) DescribeEventBus(ctx context.Context, nameOrARN string) (EventBusSummary, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	name := normalizeBusName(nameOrARN)
	ctxWithMeta, _ := c.withAuditMetadata(ctx, "events.DescribeEventBus")
	if _, err := c.transport.TopicExists(ctxWithMeta, c.topicPath(name)); err != nil {
		return EventBusSummary{}, MapPubSubError(err)
	}
	return EventBusSummary{
		Name: name,
		Arn:  fmt.Sprintf("arn:aws:events:%s:%s:event-bus/%s", c.awsRegion, c.awsAccountID, name),
	}, nil
}

func (c *Client) withAuditMetadata(ctx context.Context, srcOp string) (context.Context, core.AuditHeaders) {
	headers := c.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: srcOp})
	if headers.RequestReason != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, core.MetadataRequestReason, headers.RequestReason)
	}
	return ctx, headers
}

func (c *Client) stampAuditAttributes(ctx context.Context, attrs map[string]string, headers core.AuditHeaders) map[string]string {
	if actor, ok := c.EffectiveAuditActor(ctx); ok && strings.TrimSpace(actor.Actor) != "" {
		return core.InjectPubSubAuditAttributes(attrs, actor.Actor)
	}
	for k, v := range headers.PubSubAttributes {
		attrs[k] = v
	}
	return attrs
}

func (c *Client) topicPath(busName string) string {
	norm := strings.NewReplacer(".", "-", "_", "-").Replace(normalizeBusName(busName))
	return "projects/" + c.projectID + "/topics/" + c.topicPrefix + norm
}

func normalizeBusName(nameOrARN string) string {
	s := strings.TrimSpace(nameOrARN)
	if s == "" || s == "default" {
		return "default"
	}
	if strings.HasPrefix(s, "arn:") {
		if idx := strings.Index(s, ":event-bus/"); idx >= 0 {
			rest := s[idx+len(":event-bus/"):]
			if rest != "" {
				return rest
			}
		}
	}
	return s
}

func sanitizeCEToken(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "unknown"
	}
	var b strings.Builder
	b.Grow(len(trimmed))
	for i := 0; i < len(trimmed); i++ {
		c := trimmed[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

func normalizeCEType(source, detailType string) string {
	return "eb." + sanitizeCEToken(source) + "." + sanitizeCEToken(detailType)
}

func resolveTraceparent(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if tc, err := core.ParseXRayTraceID(s); err == nil {
		if tp, err := core.FormatW3CTraceparent(tc); err == nil {
			return tp
		}
	}
	if tc, err := core.ParseW3CTraceparent(s); err == nil {
		if tp, err := core.FormatW3CTraceparent(tc); err == nil {
			return tp
		}
	}
	return ""
}

func parseDetailObject(raw string) (map[string]any, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed[0] != '{' {
		return nil, fmt.Errorf("not a json object")
	}
	dec := json.NewDecoder(bytes.NewReader([]byte(trimmed)))
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("trailing tokens")
	}
	obj, ok := v.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("not a json object")
	}
	return obj, nil
}

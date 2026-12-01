package eventgrid

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pubsub "cloud.google.com/go/pubsub/v2/apiv1"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"github.com/google/uuid"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

// PulledEvent is a CloudEvent record pulled from a subscription driver.
type PulledEvent struct {
	AckID           string
	Event           CloudEvent
	Attributes      map[string]string
	DeliveryAttempt int
}

// PullDriver abstracts Pub/Sub or in-memory topic/subscription storage for Namespace Pull Delivery.
type PullDriver interface {
	BackendName() string
	HealthCheck(ctx context.Context) error
	Close() error

	EnsureTopic(ctx context.Context, topicShort string) error
	EnsureSubscription(ctx context.Context, topicShort, subShort string, ackSecs int32, dlqTopicShort string, maxDeliv int32, psFilter string, localFilter *SubscriptionFilter, domainTopicFilter string) error
	Publish(ctx context.Context, topicShort string, ce CloudEvent, attrs map[string]string) error
	Pull(ctx context.Context, subShort string, maxEvents int, maxWait time.Duration) ([]PulledEvent, error)
	Acknowledge(ctx context.Context, subShort, ackID string) error
	ModifyAckDeadline(ctx context.Context, subShort, ackID string, delaySeconds int32) error
	PublishToDLQ(ctx context.Context, dlqTopicShort string, ce CloudEvent, attrs map[string]string) error
}

// --- In-Memory PullDriver ---

type memQueueItem struct {
	AckID         string
	Event         CloudEvent
	Attributes    map[string]string
	DeliveryCount int
	VisibleAt     time.Time
	InFlight      bool
}

type memSubState struct {
	TopicShort        string
	SubShort          string
	AckDeadline       time.Duration
	DLQTopicShort     string
	MaxDeliveryCount  int
	LocalFilter       *SubscriptionFilter
	DomainTopicFilter string
	Items             []*memQueueItem
	NotifyCh          chan struct{}
}

// MemoryDriver implements PullDriver in memory for local / unit / E2E runs without Pub/Sub emulator.
type MemoryDriver struct {
	mu     sync.Mutex
	topics map[string]map[string]*memSubState // topicShort -> subShort -> state
	subs   map[string]*memSubState            // subShort -> state
	seq    atomic.Int64
	clock  func() time.Time
}

// NewMemoryDriver creates an in-memory PullDriver.
func NewMemoryDriver() *MemoryDriver {
	return &MemoryDriver{
		topics: make(map[string]map[string]*memSubState),
		subs:   make(map[string]*memSubState),
		clock:  time.Now,
	}
}

func (m *MemoryDriver) BackendName() string { return "memory" }

func (m *MemoryDriver) HealthCheck(context.Context) error { return nil }

func (m *MemoryDriver) Close() error { return nil }

func (m *MemoryDriver) EnsureTopic(_ context.Context, topicShort string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.topics[topicShort]; !ok {
		m.topics[topicShort] = make(map[string]*memSubState)
	}
	return nil
}

func (m *MemoryDriver) EnsureSubscription(_ context.Context, topicShort, subShort string, ackSecs int32, dlqTopicShort string, maxDeliv int32, _ string, localFilter *SubscriptionFilter, domainTopicFilter string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.topics[topicShort]; !ok {
		m.topics[topicShort] = make(map[string]*memSubState)
	}
	if dlqTopicShort != "" {
		if _, ok := m.topics[dlqTopicShort]; !ok {
			m.topics[dlqTopicShort] = make(map[string]*memSubState)
		}
	}
	if _, exists := m.subs[subShort]; exists {
		return nil
	}
	if ackSecs <= 0 {
		ackSecs = DefaultLockDurationSecs
	}
	if maxDeliv <= 0 {
		maxDeliv = 10
	}
	st := &memSubState{
		TopicShort:        topicShort,
		SubShort:          subShort,
		AckDeadline:       time.Duration(ackSecs) * time.Second,
		DLQTopicShort:     dlqTopicShort,
		MaxDeliveryCount:  int(maxDeliv),
		LocalFilter:       localFilter,
		DomainTopicFilter: domainTopicFilter,
		NotifyCh:          make(chan struct{}, 16),
	}
	m.topics[topicShort][subShort] = st
	m.subs[subShort] = st
	return nil
}

func (m *MemoryDriver) Publish(_ context.Context, topicShort string, ce CloudEvent, attrs map[string]string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	subsMap, ok := m.topics[topicShort]
	if !ok {
		return nil
	}
	now := m.clock().UTC()
	for _, st := range subsMap {
		if st.DomainTopicFilter != "" {
			if !strings.EqualFold(ce.ExtensionString("egdomaintopic"), st.DomainTopicFilter) {
				continue
			}
		}
		if st.LocalFilter != nil && !st.LocalFilter.Matches(ce) {
			continue
		}
		clonedAttrs := make(map[string]string, len(attrs))
		for k, v := range attrs {
			clonedAttrs[k] = v
		}
		st.Items = append(st.Items, &memQueueItem{
			AckID:      fmt.Sprintf("mem-%d-%s", m.seq.Add(1), uuid.NewString()),
			Event:      ce,
			Attributes: clonedAttrs,
			VisibleAt:  now,
		})
		select {
		case st.NotifyCh <- struct{}{}:
		default:
		}
	}
	return nil
}

func (m *MemoryDriver) PublishToDLQ(ctx context.Context, dlqTopicShort string, ce CloudEvent, attrs map[string]string) error {
	return m.Publish(ctx, dlqTopicShort, ce, attrs)
}

func (m *MemoryDriver) Pull(ctx context.Context, subShort string, maxEvents int, maxWait time.Duration) ([]PulledEvent, error) {
	if maxEvents <= 0 {
		maxEvents = 1
	}
	if maxEvents > 100 {
		maxEvents = 100
	}

	deadline := m.clock().Add(maxWait)
	for {
		m.mu.Lock()
		st, ok := m.subs[subShort]
		if !ok {
			m.mu.Unlock()
			return nil, &errmap.DomainError{
				Kind:       errmap.KindNotFound,
				HTTPStatus: 404,
				Code:       "ResourceNotFound",
				Message:    fmt.Sprintf("Event subscription %q not found.", subShort),
			}
		}
		notifyCh := st.NotifyCh
		now := m.clock().UTC()
		var pulled []PulledEvent
		for _, it := range st.Items {
			if len(pulled) >= maxEvents {
				break
			}
			if !it.InFlight || !now.Before(it.VisibleAt) {
				if now.Before(it.VisibleAt) {
					continue
				}
				it.InFlight = true
				it.DeliveryCount++
				it.VisibleAt = now.Add(st.AckDeadline)
				it.AckID = fmt.Sprintf("mem-%d-%s", m.seq.Add(1), uuid.NewString())
				clonedAttrs := make(map[string]string, len(it.Attributes))
				for k, v := range it.Attributes {
					clonedAttrs[k] = v
				}
				pulled = append(pulled, PulledEvent{
					AckID:           it.AckID,
					Event:           it.Event,
					Attributes:      clonedAttrs,
					DeliveryAttempt: it.DeliveryCount,
				})
			}
		}
		m.mu.Unlock()

		if len(pulled) > 0 || maxWait <= 0 || !m.clock().Before(deadline) {
			return pulled, nil
		}

		waitRem := time.Until(deadline)
		if waitRem <= 0 {
			return nil, nil
		}
		if waitRem > 100*time.Millisecond {
			waitRem = 100 * time.Millisecond
		}
		timer := time.NewTimer(waitRem)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-notifyCh:
			timer.Stop()
		case <-timer.C:
		}
	}
}

func tokenLostDomainErr() *errmap.DomainError {
	return &errmap.DomainError{
		Kind:    errmap.KindLockLost,
		Code:    "TokenLost",
		Message: "Lock token has expired or is invalid.",
	}
}

func (m *MemoryDriver) Acknowledge(_ context.Context, subShort, ackID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	st, ok := m.subs[subShort]
	if !ok {
		return tokenLostDomainErr()
	}
	for i, it := range st.Items {
		if it.AckID == ackID {
			st.Items = append(st.Items[:i], st.Items[i+1:]...)
			return nil
		}
	}
	return tokenLostDomainErr()
}

func (m *MemoryDriver) ModifyAckDeadline(_ context.Context, subShort, ackID string, delaySeconds int32) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	st, ok := m.subs[subShort]
	if !ok {
		return tokenLostDomainErr()
	}
	now := m.clock().UTC()
	for _, it := range st.Items {
		if it.AckID == ackID {
			if delaySeconds <= 0 {
				it.InFlight = false
				it.VisibleAt = now
				select {
				case st.NotifyCh <- struct{}{}:
				default:
				}
			} else {
				it.InFlight = true
				it.VisibleAt = now.Add(time.Duration(delaySeconds) * time.Second)
			}
			return nil
		}
	}
	return tokenLostDomainErr()
}

// --- Cloud Pub/Sub PullDriver ---

type psSubMeta struct {
	TopicShort        string
	SubShort          string
	LocalFilter       *SubscriptionFilter
	DomainTopicFilter string
}

// PubSubDriver implements PullDriver against Cloud Pub/Sub / PUBSUB_EMULATOR_HOST.
type PubSubDriver struct {
	cfg        Config
	topicAdmin *pubsub.TopicAdminClient
	subAdmin   *pubsub.SubscriptionAdminClient
	mu         sync.RWMutex
	subs       map[string]psSubMeta
}

// NewPubSubDriver initializes Pub/Sub gRPC admin clients via gcpclient.BuildDialConfig.
func NewPubSubDriver(ctx context.Context, cfg Config) (*PubSubDriver, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var dialOpts []gcpclient.Option
	if cfg.PubSubEmulatorHost != "" {
		dialOpts = append(dialOpts, gcpclient.WithEnvLookup(func(k string) (string, bool) {
			if k == gcpclient.EnvPubSubEmulator {
				return cfg.PubSubEmulatorHost, true
			}
			return "", false
		}))
	} else {
		creds := gcpclient.NewADCBearerCredentials(gcpclient.ServicePubSub)
		dialOpts = append(dialOpts, gcpclient.WithPerRPCCredentials(creds))
	}

	dc, err := gcpclient.BuildDialConfig(gcpclient.ServicePubSub, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("eventgrid: build pubsub dial config: %w", err)
	}
	clientOpts := []option.ClientOption{option.WithEndpoint(dc.Endpoint)}
	if dc.IsEmulator {
		clientOpts = append(clientOpts, option.WithoutAuthentication())
	}
	for _, dOpt := range dc.GRPCDialOptions {
		clientOpts = append(clientOpts, option.WithGRPCDialOption(dOpt))
	}

	topicAdmin, err := pubsub.NewTopicAdminClient(ctx, clientOpts...)
	if err != nil {
		return nil, fmt.Errorf("eventgrid: NewTopicAdminClient: %w", err)
	}
	subAdmin, err := pubsub.NewSubscriptionAdminClient(ctx, clientOpts...)
	if err != nil {
		_ = topicAdmin.Close()
		return nil, fmt.Errorf("eventgrid: NewSubscriptionAdminClient: %w", err)
	}

	return &PubSubDriver{
		cfg:        cfg,
		topicAdmin: topicAdmin,
		subAdmin:   subAdmin,
		subs:       make(map[string]psSubMeta),
	}, nil
}

func (d *PubSubDriver) BackendName() string { return "pubsub" }

func (d *PubSubDriver) HealthCheck(ctx context.Context) error {
	if d.cfg.PubSubEmulatorHost == "" {
		return nil
	}
	dialer := net.Dialer{Timeout: 250 * time.Millisecond}
	conn, err := dialer.DialContext(ctx, "tcp", d.cfg.PubSubEmulatorHost)
	if err != nil {
		return fmt.Errorf("pubsub emulator unreachable at %s: %w", d.cfg.PubSubEmulatorHost, err)
	}
	_ = conn.Close()
	return nil
}

func (d *PubSubDriver) Close() error {
	var err1, err2 error
	if d.topicAdmin != nil {
		err1 = d.topicAdmin.Close()
	}
	if d.subAdmin != nil {
		err2 = d.subAdmin.Close()
	}
	if err1 != nil {
		return err1
	}
	return err2
}

func (d *PubSubDriver) fullTopic(short string) string {
	return fmt.Sprintf("projects/%s/topics/%s", d.cfg.GCPProjectID, short)
}

func (d *PubSubDriver) fullSub(short string) string {
	return fmt.Sprintf("projects/%s/subscriptions/%s", d.cfg.GCPProjectID, short)
}

func (d *PubSubDriver) EnsureTopic(ctx context.Context, topicShort string) error {
	_, err := d.topicAdmin.CreateTopic(ctx, &pubsubpb.Topic{Name: d.fullTopic(topicShort)})
	if err != nil && status.Code(err) != codes.AlreadyExists {
		return err
	}
	return nil
}

func (d *PubSubDriver) EnsureSubscription(ctx context.Context, topicShort, subShort string, ackSecs int32, dlqTopicShort string, maxDeliv int32, psFilter string, localFilter *SubscriptionFilter, domainTopicFilter string) error {
	if err := d.EnsureTopic(ctx, topicShort); err != nil {
		return err
	}
	if dlqTopicShort != "" {
		if err := d.EnsureTopic(ctx, dlqTopicShort); err != nil {
			return err
		}
		_, err := d.subAdmin.CreateSubscription(ctx, &pubsubpb.Subscription{
			Name:               d.fullSub(dlqTopicShort + "-sub"),
			Topic:              d.fullTopic(dlqTopicShort),
			AckDeadlineSeconds: 60,
		})
		if err != nil && status.Code(err) != codes.AlreadyExists {
			return err
		}
	}
	if ackSecs < 10 {
		ackSecs = 10
	} else if ackSecs > 600 {
		ackSecs = 600
	}
	req := &pubsubpb.Subscription{
		Name:               d.fullSub(subShort),
		Topic:              d.fullTopic(topicShort),
		AckDeadlineSeconds: ackSecs,
		Filter:             psFilter,
	}
	if dlqTopicShort != "" && maxDeliv >= 5 && maxDeliv <= 100 {
		req.DeadLetterPolicy = &pubsubpb.DeadLetterPolicy{
			DeadLetterTopic:     d.fullTopic(dlqTopicShort),
			MaxDeliveryAttempts: maxDeliv,
		}
	}
	if _, err := d.subAdmin.CreateSubscription(ctx, req); err != nil && status.Code(err) != codes.AlreadyExists {
		return err
	}
	d.mu.Lock()
	d.subs[subShort] = psSubMeta{
		TopicShort:        topicShort,
		SubShort:          subShort,
		LocalFilter:       localFilter,
		DomainTopicFilter: domainTopicFilter,
	}
	d.mu.Unlock()
	return nil
}

func (d *PubSubDriver) Publish(ctx context.Context, topicShort string, ce CloudEvent, attrs map[string]string) error {
	raw, err := json.Marshal(ce)
	if err != nil {
		return err
	}
	msgAttrs := make(map[string]string, len(attrs)+6)
	for k, v := range attrs {
		msgAttrs[k] = v
	}
	msgAttrs["ce-specversion"] = ce.SpecVersion
	msgAttrs["ce-id"] = ce.ID
	msgAttrs["ce-source"] = ce.Source
	msgAttrs["ce-type"] = ce.Type
	if ce.Subject != "" {
		msgAttrs["ce-subject"] = ce.Subject
	}
	if ce.Time != "" {
		msgAttrs["ce-time"] = ce.Time
	}
	if dt := ce.ExtensionString("egdomaintopic"); dt != "" {
		msgAttrs["egdomaintopic"] = dt
	}
	_, err = d.topicAdmin.Publish(ctx, &pubsubpb.PublishRequest{
		Topic: d.fullTopic(topicShort),
		Messages: []*pubsubpb.PubsubMessage{
			{
				Data:       raw,
				Attributes: msgAttrs,
			},
		},
	})
	return err
}

func (d *PubSubDriver) PublishToDLQ(ctx context.Context, dlqTopicShort string, ce CloudEvent, attrs map[string]string) error {
	if err := d.EnsureTopic(ctx, dlqTopicShort); err != nil {
		return err
	}
	return d.Publish(ctx, dlqTopicShort, ce, attrs)
}

func (d *PubSubDriver) Pull(ctx context.Context, subShort string, maxEvents int, maxWait time.Duration) ([]PulledEvent, error) {
	if maxEvents <= 0 {
		maxEvents = 1
	}
	if maxEvents > 100 {
		maxEvents = 100
	}
	d.mu.RLock()
	meta, hasMeta := d.subs[subShort]
	d.mu.RUnlock()

	deadline := time.Now().Add(maxWait)
	for {
		callTimeout := 2 * time.Second
		if maxWait > 0 {
			rem := time.Until(deadline)
			if rem <= 0 {
				return []PulledEvent{}, nil
			}
			callTimeout = rem
			if callTimeout > 5*time.Second {
				callTimeout = 5 * time.Second
			}
		}
		callCtx, cancel := context.WithTimeout(ctx, callTimeout)
		resp, err := d.subAdmin.Pull(callCtx, &pubsubpb.PullRequest{
			Subscription:      d.fullSub(subShort),
			ReturnImmediately: maxWait <= 0,
			MaxMessages:       int32(maxEvents),
		})
		cancel()
		if err != nil {
			if (status.Code(err) == codes.DeadlineExceeded || (callCtx.Err() == context.DeadlineExceeded && ctx.Err() == nil)) && ctx.Err() == nil {
				if maxWait <= 0 || !time.Now().Before(deadline) {
					return []PulledEvent{}, nil
				}
				wait := 75 * time.Millisecond
				if rem := time.Until(deadline); rem < wait {
					wait = rem
				}
				if wait > 0 {
					select {
					case <-ctx.Done():
						return nil, ctx.Err()
					case <-time.After(wait):
					}
				}
				continue
			}
			return nil, err
		}

		var out []PulledEvent
		for _, rm := range resp.GetReceivedMessages() {
			if rm.GetMessage() == nil {
				continue
			}
			var ce CloudEvent
			if uErr := json.Unmarshal(rm.Message.Data, &ce); uErr != nil || ce.SpecVersion == "" {
				// Reconstruct CloudEvent if raw data was published directly to Pub/Sub.
				attrs := rm.Message.GetAttributes()
				var dataVal any
				_ = json.Unmarshal(rm.Message.Data, &dataVal)
				if dataVal == nil && len(rm.Message.Data) > 0 {
					dataVal = string(rm.Message.Data)
				}
				ce = CloudEvent{
					SpecVersion: firstNonEmpty(attrs["ce-specversion"], "1.0"),
					ID:          firstNonEmpty(attrs["ce-id"], rm.Message.MessageId),
					Source:      firstNonEmpty(attrs["ce-source"], "/pubsub"),
					Type:        firstNonEmpty(attrs["ce-type"], "com.google.cloud.pubsub.message"),
					Subject:     attrs["ce-subject"],
					Time:        attrs["ce-time"],
					Data:        dataVal,
				}
			}

			// Enforce local Event Grid filters (for advanced/case-insensitive filters Pub/Sub filter syntax doesn't express natively).
			if hasMeta {
				if meta.DomainTopicFilter != "" && !strings.EqualFold(ce.ExtensionString("egdomaintopic"), meta.DomainTopicFilter) {
					_ = d.Acknowledge(ctx, subShort, rm.AckId)
					continue
				}
				if meta.LocalFilter != nil && !meta.LocalFilter.Matches(ce) {
					_ = d.Acknowledge(ctx, subShort, rm.AckId)
					continue
				}
			}

			attempt := int(rm.GetDeliveryAttempt())
			if attempt < 1 {
				attempt = 1
			}
			out = append(out, PulledEvent{
				AckID:           rm.AckId,
				Event:           ce,
				Attributes:      rm.Message.GetAttributes(),
				DeliveryAttempt: attempt,
			})
		}

		if len(out) > 0 || maxWait <= 0 || !time.Now().Before(deadline) {
			if out == nil {
				out = []PulledEvent{}
			}
			return out, nil
		}
		wait := 75 * time.Millisecond
		if rem := time.Until(deadline); rem < wait {
			wait = rem
		}
		if wait > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(wait):
			}
		}
	}
}

func (d *PubSubDriver) Acknowledge(ctx context.Context, subShort, ackID string) error {
	return d.subAdmin.Acknowledge(ctx, &pubsubpb.AcknowledgeRequest{
		Subscription: d.fullSub(subShort),
		AckIds:       []string{ackID},
	})
}

func (d *PubSubDriver) ModifyAckDeadline(ctx context.Context, subShort, ackID string, delaySeconds int32) error {
	if delaySeconds > 600 {
		delaySeconds = 600
	}
	return d.subAdmin.ModifyAckDeadline(ctx, &pubsubpb.ModifyAckDeadlineRequest{
		Subscription:       d.fullSub(subShort),
		AckIds:             []string{ackID},
		AckDeadlineSeconds: delaySeconds,
	})
}

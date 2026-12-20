package sqssns

import (
	"context"
	"fmt"
	"maps"
	"math"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	pubsub "cloud.google.com/go/pubsub/v2/apiv1"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"github.com/google/uuid"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

// PubSubDriver implements QueueBroker against Google Cloud Pub/Sub (or PUBSUB_EMULATOR_HOST)
// plus Cloud Tasks for DelaySeconds > 0.
type PubSubDriver struct {
	cfg        Config
	topicAdmin *pubsub.TopicAdminClient
	subAdmin   *pubsub.SubscriptionAdminClient
	tasks      *CloudTasksClient
	clock      func() time.Time

	mu       sync.RWMutex
	queues   map[string]QueueMeta
	queueGen map[string]uint64
	bySub    map[string]QueueMeta
	topics   map[string]TopicMeta
	subs     map[string][]SubscriptionMeta
	subARN   map[string]SubscriptionMeta

	stateMu        sync.Mutex
	attempts       map[string]int                                             // sub+"\x00"+psMsgID -> count
	ackMeta        map[string]psAckMeta                                       // sub+"\x00"+ackID -> meta
	inFlightGroups map[string]map[string]map[string]psGroupLease              // sub -> orderingKey -> ackID -> lease
	fifoOrder      map[string]map[string][]string                             // sub -> orderingKey -> []sqsMsgID
	fifoSeen       map[string]map[string]struct{}                             // sub -> sqsMsgID -> seen
	fifoBuffered   map[string]map[string]map[string]*pubsubpb.ReceivedMessage // sub -> orderingKey -> sqsMsgID -> rm
	fifoPublishMu  sync.Mutex
}

type psAckMeta struct {
	psMsgID     string
	sqsMsgID    string
	orderingKey string
}

type psGroupLease struct {
	ackID     string
	expiresAt time.Time
}

// NewPubSubDriver initializes gRPC clients via gcpclient.BuildDialConfig and
// provisions seeded E2E queues/topics idempotently.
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
		return nil, fmt.Errorf("sqssns: build pubsub dial config: %w", err)
	}

	clientOpts := []option.ClientOption{
		option.WithEndpoint(dc.Endpoint),
	}
	if dc.IsEmulator {
		clientOpts = append(clientOpts, option.WithoutAuthentication())
	}
	for _, dOpt := range dc.GRPCDialOptions {
		clientOpts = append(clientOpts, option.WithGRPCDialOption(dOpt))
	}

	topicAdmin, err := pubsub.NewTopicAdminClient(ctx, clientOpts...)
	if err != nil {
		return nil, fmt.Errorf("sqssns: NewTopicAdminClient: %w", err)
	}
	subAdmin, err := pubsub.NewSubscriptionAdminClient(ctx, clientOpts...)
	if err != nil {
		_ = topicAdmin.Close()
		return nil, fmt.Errorf("sqssns: NewSubscriptionAdminClient: %w", err)
	}

	var tasks *CloudTasksClient
	if cfg.EnableCloudTasks || cfg.MockGCPEndpoint != "" {
		tasks = NewCloudTasksClient(cfg.MockGCPEndpoint, cfg.GCPProjectID, cfg.GCPRegion)
	}

	d := &PubSubDriver{
		cfg:            cfg,
		topicAdmin:     topicAdmin,
		subAdmin:       subAdmin,
		tasks:          tasks,
		clock:          time.Now,
		queues:         make(map[string]QueueMeta),
		queueGen:       make(map[string]uint64),
		bySub:          make(map[string]QueueMeta),
		topics:         make(map[string]TopicMeta),
		subs:           make(map[string][]SubscriptionMeta),
		subARN:         make(map[string]SubscriptionMeta),
		attempts:       make(map[string]int),
		ackMeta:        make(map[string]psAckMeta),
		inFlightGroups: make(map[string]map[string]map[string]psGroupLease),
		fifoOrder:      make(map[string]map[string][]string),
		fifoSeen:       make(map[string]map[string]struct{}),
		fifoBuffered:   make(map[string]map[string]map[string]*pubsubpb.ReceivedMessage),
	}

	// Best-effort seed provisioning (with bounded timeout so startup succeeds cleanly).
	seedCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for _, q := range cfg.SeedQueues {
		if _, err := d.CreateQueue(seedCtx, q, nil); err != nil {
			// Still register metadata locally when emulator starts concurrently.
			d.registerQueueMetaLocal(q, nil)
		}
	}
	for _, t := range cfg.SeedTopics {
		if _, err := d.CreateTopic(seedCtx, t, nil); err != nil {
			d.registerTopicMetaLocal(t, nil)
		}
	}
	return d, nil
}

func (d *PubSubDriver) BackendName() string { return "pubsub" }

func (d *PubSubDriver) HealthCheck(ctx context.Context) error {
	if d.cfg.PubSubEmulatorHost != "" {
		dialer := net.Dialer{Timeout: 250 * time.Millisecond}
		conn, err := dialer.DialContext(ctx, "tcp", d.cfg.PubSubEmulatorHost)
		if err != nil {
			return fmt.Errorf("pubsub emulator unreachable at %s: %w", d.cfg.PubSubEmulatorHost, err)
		}
		_ = conn.Close()
		return nil
	}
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

func (d *PubSubDriver) withAuditContext(ctx context.Context) context.Context {
	if attr, ok := audit.AttributionFromContext(ctx); ok && attr.RequestReason != "" {
		return audit.AppendGRPCRequestReason(ctx, attr.RequestReason)
	}
	return ctx
}

func (d *PubSubDriver) registerQueueMetaLocal(seed QueueSeed, tags map[string]string) QueueMeta {
	vis := seed.VisibilityTimeoutSeconds
	if vis <= 0 {
		vis = DefaultVisibilitySecs
	}
	ret := seed.MessageRetentionSeconds
	if ret <= 0 {
		ret = DefaultRetentionSecs
	}
	meta := QueueMeta{
		Name:                      seed.Name,
		ShortID:                   sanitizeSubShortID(seed.Name),
		TopicName:                 "sqs-" + seed.Name,
		SubName:                   "sqs-" + seed.Name + "-sub",
		Fifo:                      seed.Fifo || strings.HasSuffix(seed.Name, ".fifo"),
		ContentBasedDeduplication: seed.ContentBasedDeduplication,
		VisibilityTimeoutSeconds:  vis,
		MaximumMessageSize:        DefaultMaxMessageBytes,
		MessageRetentionSeconds:   ret,
		DelaySeconds:              seed.DelaySeconds,
		ReceiveWaitTimeSeconds:    seed.ReceiveWaitTimeSeconds,
		Tags:                      maps.Clone(tags),
		CreatedAt:                 d.clock().UTC(),
	}
	if seed.RedrivePolicy != nil {
		cp := *seed.RedrivePolicy
		meta.RedrivePolicy = &cp
	}
	if meta.Tags == nil {
		meta.Tags = make(map[string]string)
	}
	d.mu.Lock()
	if d.queues == nil {
		d.queues = make(map[string]QueueMeta)
	}
	if d.queueGen == nil {
		d.queueGen = make(map[string]uint64)
	}
	if d.bySub == nil {
		d.bySub = make(map[string]QueueMeta)
	}
	d.queues[seed.Name] = meta
	d.queueGen[seed.Name]++
	d.bySub[meta.SubName] = meta
	d.mu.Unlock()
	return meta
}

func (d *PubSubDriver) registerTopicMetaLocal(seed TopicSeed, tags map[string]string) TopicMeta {
	meta := TopicMeta{
		Name:        seed.Name,
		DisplayName: seed.Name,
		Fifo:        seed.Fifo || strings.HasSuffix(seed.Name, ".fifo"),
		TopicName:   "sns-" + seed.Name,
		Tags:        maps.Clone(tags),
		CreatedAt:   d.clock().UTC(),
	}
	if meta.Tags == nil {
		meta.Tags = make(map[string]string)
	}
	d.mu.Lock()
	d.topics[seed.Name] = meta
	d.mu.Unlock()
	for _, s := range seed.Subscriptions {
		_, _ = d.Subscribe(context.Background(), seed.Name, "sqs", s.QueueName, map[string]string{
			"RawMessageDelivery": strconv.FormatBool(s.RawMessageDelivery),
			"FilterPolicy":       s.FilterPolicyJSON,
			"FilterPolicyScope":  s.FilterPolicyScope,
		})
	}
	return meta
}

func (d *PubSubDriver) QueueExists(ctx context.Context, queueName string) bool {
	d.mu.RLock()
	meta, ok := d.queues[queueName]
	d.mu.RUnlock()
	if ok {
		return true
	}
	subPath := d.fullSub("sqs-" + queueName + "-sub")
	_, err := d.subAdmin.GetSubscription(d.withAuditContext(ctx), &pubsubpb.GetSubscriptionRequest{Subscription: subPath})
	if err == nil {
		_ = meta
		d.registerQueueMetaLocal(QueueSeed{Name: queueName}, nil)
		return true
	}
	return false
}

func (d *PubSubDriver) GetQueue(ctx context.Context, queueName string) (QueueMeta, bool) {
	d.mu.RLock()
	meta, ok := d.queues[queueName]
	d.mu.RUnlock()
	if ok {
		return cloneQueueMeta(meta), true
	}
	if d.QueueExists(ctx, queueName) {
		d.mu.RLock()
		meta, ok = d.queues[queueName]
		d.mu.RUnlock()
		return cloneQueueMeta(meta), ok
	}
	return QueueMeta{}, false
}

func (d *PubSubDriver) ListQueues(ctx context.Context, prefix string) ([]QueueMeta, error) {
	d.mu.RLock()
	out := make([]QueueMeta, 0, len(d.queues))
	seen := make(map[string]bool, len(d.queues))
	for name, q := range d.queues {
		if prefix == "" || strings.HasPrefix(name, prefix) {
			out = append(out, cloneQueueMeta(q))
			seen[name] = true
		}
	}
	d.mu.RUnlock()

	it := d.subAdmin.ListSubscriptions(d.withAuditContext(ctx), &pubsubpb.ListSubscriptionsRequest{
		Project: "projects/" + d.cfg.GCPProjectID,
	})
	for {
		sub, err := it.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			break
		}
		short := sub.Name[strings.LastIndexByte(sub.Name, '/')+1:]
		if strings.HasPrefix(short, "sqs-") && strings.HasSuffix(short, "-sub") {
			qName := strings.TrimSuffix(strings.TrimPrefix(short, "sqs-"), "-sub")
			if !seen[qName] && (prefix == "" || strings.HasPrefix(qName, prefix)) {
				out = append(out, QueueMeta{Name: qName, ShortID: sanitizeSubShortID(qName), TopicName: "sqs-" + qName, SubName: short})
				seen[qName] = true
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (d *PubSubDriver) ListDeadLetterSourceQueues(_ context.Context, dlqName string) ([]QueueMeta, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if _, ok := d.queues[dlqName]; !ok {
		return nil, queueNotFoundErr(dlqName)
	}
	var out []QueueMeta
	for _, q := range d.queues {
		if q.RedrivePolicy != nil && q.RedrivePolicy.DeadLetterTarget == dlqName {
			out = append(out, cloneQueueMeta(q))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (d *PubSubDriver) CreateQueue(ctx context.Context, seed QueueSeed, tags map[string]string) (QueueMeta, error) {
	meta := d.registerQueueMetaLocal(seed, tags)
	actx := d.withAuditContext(ctx)

	topicFull := d.fullTopic(meta.TopicName)
	if _, err := d.topicAdmin.CreateTopic(actx, &pubsubpb.Topic{Name: topicFull}); err != nil && status.Code(err) != codes.AlreadyExists {
		return QueueMeta{}, err
	}

	ackSecs := int32(meta.VisibilityTimeoutSeconds)
	if ackSecs < 10 {
		ackSecs = 10
	} else if ackSecs > 600 {
		ackSecs = 600
	}
	subReq := &pubsubpb.Subscription{
		Name:                     d.fullSub(meta.SubName),
		Topic:                    topicFull,
		AckDeadlineSeconds:       ackSecs,
		EnableMessageOrdering:    meta.Fifo,
		MessageRetentionDuration: durationpb.New(time.Duration(meta.MessageRetentionSeconds) * time.Second),
	}
	if meta.RedrivePolicy != nil && meta.RedrivePolicy.DeadLetterTarget != "" {
		dlqTopic := d.fullTopic("sqs-" + meta.RedrivePolicy.DeadLetterTarget)
		_, _ = d.topicAdmin.CreateTopic(actx, &pubsubpb.Topic{Name: dlqTopic})
		maxAtt := int32(meta.RedrivePolicy.MaxReceiveCount)
		if maxAtt < 5 {
			maxAtt = 5
		} else if maxAtt > 100 {
			maxAtt = 100
		}
		subReq.DeadLetterPolicy = &pubsubpb.DeadLetterPolicy{
			DeadLetterTopic:     dlqTopic,
			MaxDeliveryAttempts: maxAtt,
		}
	}
	if _, err := d.subAdmin.CreateSubscription(actx, subReq); err != nil && status.Code(err) != codes.AlreadyExists {
		return QueueMeta{}, err
	}
	return cloneQueueMeta(meta), nil
}

func (d *PubSubDriver) SetQueueAttributes(_ context.Context, queueName string, attrs map[string]string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	q, ok := d.queues[queueName]
	if !ok {
		return queueNotFoundErr(queueName)
	}
	if err := applyQueueAttributes(&q, attrs); err != nil {
		return err
	}
	d.queues[queueName] = q
	d.bySub[q.SubName] = q
	return nil
}

func (d *PubSubDriver) clearSubRuntimeState(subName string) {
	d.stateMu.Lock()
	defer d.stateMu.Unlock()
	delete(d.inFlightGroups, subName)
	delete(d.fifoOrder, subName)
	delete(d.fifoSeen, subName)
	delete(d.fifoBuffered, subName)
	prefix := subName + "\x00"
	for k := range d.attempts {
		if strings.HasPrefix(k, prefix) {
			delete(d.attempts, k)
		}
	}
	for k := range d.ackMeta {
		if strings.HasPrefix(k, prefix) {
			delete(d.ackMeta, k)
		}
	}
}

func (d *PubSubDriver) DeleteQueue(ctx context.Context, queueName string) error {
	d.mu.RLock()
	meta, hasLocal := d.queues[queueName]
	startGen := d.queueGen[queueName]
	d.mu.RUnlock()

	subName := "sqs-" + queueName + "-sub"
	topicName := "sqs-" + queueName
	if hasLocal {
		subName = meta.SubName
		topicName = meta.TopicName
	}

	actx := d.withAuditContext(ctx)
	subExisted := true
	if err := d.subAdmin.DeleteSubscription(actx, &pubsubpb.DeleteSubscriptionRequest{Subscription: d.fullSub(subName)}); err != nil {
		if status.Code(err) == codes.NotFound {
			subExisted = false
		} else {
			return err
		}
	}
	topicExisted := true
	if err := d.topicAdmin.DeleteTopic(actx, &pubsubpb.DeleteTopicRequest{Topic: d.fullTopic(topicName)}); err != nil {
		if status.Code(err) == codes.NotFound {
			topicExisted = false
		} else {
			return err
		}
	}

	if !hasLocal && !subExisted && !topicExisted {
		return queueNotFoundErr(queueName)
	}

	d.mu.Lock()
	if cur, ok := d.queues[queueName]; ok && (!hasLocal || d.queueGen[queueName] == startGen) {
		delete(d.queues, queueName)
		delete(d.bySub, cur.SubName)
	}
	d.mu.Unlock()

	d.clearSubRuntimeState(subName)
	return nil
}

func (d *PubSubDriver) TagQueue(_ context.Context, queueName string, tags map[string]string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	q, ok := d.queues[queueName]
	if !ok {
		return queueNotFoundErr(queueName)
	}
	if q.Tags == nil {
		q.Tags = make(map[string]string)
	}
	maps.Copy(q.Tags, tags)
	d.queues[queueName] = q
	return nil
}

func (d *PubSubDriver) UntagQueue(_ context.Context, queueName string, keys []string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	q, ok := d.queues[queueName]
	if !ok {
		return queueNotFoundErr(queueName)
	}
	for _, k := range keys {
		delete(q.Tags, k)
	}
	d.queues[queueName] = q
	return nil
}

func (d *PubSubDriver) ListQueueTags(_ context.Context, queueName string) (map[string]string, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	q, ok := d.queues[queueName]
	if !ok {
		return nil, queueNotFoundErr(queueName)
	}
	return maps.Clone(q.Tags), nil
}

func (d *PubSubDriver) ApproximateDepth(_ context.Context, _ string) (int, int, int) {
	return 0, 0, 0
}

func (d *PubSubDriver) PublishToQueue(ctx context.Context, queueName string, req PublishReq) (string, error) {
	meta, ok := d.GetQueue(ctx, queueName)
	if !ok {
		return "", queueNotFoundErr(queueName)
	}
	topicFull := d.fullTopic(meta.TopicName)
	attrs := maps.Clone(req.Attributes)
	if attrs == nil {
		attrs = make(map[string]string)
	}
	msgID := req.PreMessageID
	if msgID == "" {
		msgID = uuid.NewString()
	}
	attrs["_sqs_id"] = msgID

	if req.Delay > 0 && d.tasks != nil {
		_, err := d.tasks.EnqueueDelayedPublish(ctx, topicFull, []byte(req.Body), attrs, req.OrderingKey, d.clock().Add(req.Delay))
		if err != nil {
			return "", err
		}
		return msgID, nil
	}

	if meta.Fifo && req.OrderingKey != "" {
		d.fifoPublishMu.Lock()
		d.enqueueFIFOOrder(meta.SubName, req.OrderingKey, msgID)
		_, err := d.topicAdmin.Publish(d.withAuditContext(ctx), &pubsubpb.PublishRequest{
			Topic: topicFull,
			Messages: []*pubsubpb.PubsubMessage{
				{
					Data:        []byte(req.Body),
					Attributes:  attrs,
					OrderingKey: req.OrderingKey,
				},
			},
		})
		if err != nil {
			d.removeFIFOOrder(meta.SubName, req.OrderingKey, msgID)
			d.fifoPublishMu.Unlock()
			return "", err
		}
		d.fifoPublishMu.Unlock()
		return msgID, nil
	}

	_, err := d.topicAdmin.Publish(d.withAuditContext(ctx), &pubsubpb.PublishRequest{
		Topic: topicFull,
		Messages: []*pubsubpb.PubsubMessage{
			{
				Data:        []byte(req.Body),
				Attributes:  attrs,
				OrderingKey: req.OrderingKey,
			},
		},
	})
	if err != nil {
		return "", err
	}
	return msgID, nil
}

func (d *PubSubDriver) enqueueFIFOOrder(subName, orderingKey, msgID string) {
	d.stateMu.Lock()
	defer d.stateMu.Unlock()
	if d.fifoOrder == nil {
		d.fifoOrder = make(map[string]map[string][]string)
	}
	if d.fifoSeen == nil {
		d.fifoSeen = make(map[string]map[string]struct{})
	}
	if d.fifoOrder[subName] == nil {
		d.fifoOrder[subName] = make(map[string][]string)
	}
	if d.fifoSeen[subName] == nil {
		d.fifoSeen[subName] = make(map[string]struct{})
	}
	d.fifoOrder[subName][orderingKey] = append(d.fifoOrder[subName][orderingKey], msgID)
	d.fifoSeen[subName][msgID] = struct{}{}
}

func (d *PubSubDriver) removeFIFOOrder(subName, orderingKey, msgID string) {
	d.stateMu.Lock()
	defer d.stateMu.Unlock()
	d.removeFIFOOrderLocked(subName, orderingKey, msgID)
}

func (d *PubSubDriver) removeFIFOOrderLocked(subName, orderingKey, msgID string) {
	if groups := d.fifoOrder[subName]; groups != nil {
		q := groups[orderingKey]
		for i, id := range q {
			if id == msgID {
				q = append(q[:i], q[i+1:]...)
				break
			}
		}
		if len(q) == 0 {
			delete(groups, orderingKey)
		} else {
			groups[orderingKey] = q
		}
	}
	if bufSub := d.fifoBuffered[subName]; bufSub != nil {
		if bufGrp := bufSub[orderingKey]; bufGrp != nil {
			delete(bufGrp, msgID)
		}
	}
}

func (d *PubSubDriver) popReadyBufferedFIFO(subName string, maxMessages int) []*pubsubpb.ReceivedMessage {
	d.stateMu.Lock()
	defer d.stateMu.Unlock()
	if maxMessages <= 0 {
		return nil
	}
	groups := d.fifoOrder[subName]
	bufSub := d.fifoBuffered[subName]
	if len(groups) == 0 || len(bufSub) == 0 {
		return nil
	}
	keys := make([]string, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	now := d.clock()
	var ready []*pubsubpb.ReceivedMessage
	for _, okKey := range keys {
		if len(ready) >= maxMessages {
			break
		}
		q := groups[okKey]
		if len(q) == 0 {
			continue
		}
		if d.isGroupInFlightLocked(subName, okKey, now) {
			continue
		}
		bufGrp := bufSub[okKey]
		if bufGrp == nil {
			continue
		}
		for idx := 0; idx < len(q) && len(ready) < maxMessages; idx++ {
			msgID := q[idx]
			rm, ok := bufGrp[msgID]
			if !ok || rm == nil {
				break
			}
			delete(bufGrp, msgID)
			d.addGroupLeaseLocked(subName, okKey, rm.AckId, now)
			ready = append(ready, rm)
		}
	}
	return ready
}

func (d *PubSubDriver) toReceivedMsg(subName string, rm *pubsubpb.ReceivedMessage) ReceivedMsg {
	msgID := rm.Message.MessageId
	if customID := rm.Message.Attributes["_sqs_id"]; customID != "" {
		msgID = customID
	}
	pubTime := d.clock().UTC()
	if rm.Message.PublishTime != nil {
		pubTime = rm.Message.PublishTime.AsTime()
	}
	localAttempt := d.recordDeliveryAttempt(subName, rm.Message.MessageId, msgID, rm.AckId, rm.Message.OrderingKey)
	attempt := int(rm.DeliveryAttempt)
	if attempt < localAttempt {
		attempt = localAttempt
	}
	if attempt <= 0 {
		attempt = 1
	}
	return ReceivedMsg{
		MessageID:       msgID,
		AckID:           rm.AckId,
		Body:            string(rm.Message.Data),
		Attributes:      maps.Clone(rm.Message.Attributes),
		OrderingKey:     rm.Message.OrderingKey,
		PublishTime:     pubTime,
		DeliveryAttempt: attempt,
	}
}

func (d *PubSubDriver) PullQueue(ctx context.Context, queueName string, maxMessages int, wait time.Duration) ([]ReceivedMsg, error) {
	meta, ok := d.GetQueue(ctx, queueName)
	if !ok {
		return nil, queueNotFoundErr(queueName)
	}
	if maxMessages <= 0 {
		maxMessages = 1
	}

	var deadline time.Time
	if wait > 0 {
		deadline = d.clock().Add(wait)
	}

	var out []ReceivedMsg
	zeroWaitBufferedTries := 0
	for {
		if meta.Fifo {
			if ready := d.popReadyBufferedFIFO(meta.SubName, maxMessages); len(ready) > 0 {
				for _, rm := range ready {
					out = append(out, d.toReceivedMsg(meta.SubName, rm))
				}
				return out, nil
			}
		}

		pullTimeout := 300 * time.Millisecond
		if !deadline.IsZero() {
			rem := deadline.Sub(d.clock())
			if rem <= 0 {
				return nil, nil
			}
			if rem < pullTimeout {
				pullTimeout = rem
			}
		}
		maxMsgs32 := int32(1)
		if maxMessages > 0 && maxMessages <= math.MaxInt32 {
			maxMsgs32 = int32(maxMessages)
		} else if maxMessages > math.MaxInt32 {
			maxMsgs32 = math.MaxInt32
		}
		pullCtx, cancel := context.WithTimeout(d.withAuditContext(ctx), pullTimeout)
		r, err := d.subAdmin.Pull(pullCtx, &pubsubpb.PullRequest{
			Subscription:      d.fullSub(meta.SubName),
			MaxMessages:       maxMsgs32,
			ReturnImmediately: deadline.IsZero(),
		})
		cancel()
		if err != nil {
			if status.Code(err) == codes.DeadlineExceeded || (pullCtx.Err() == context.DeadlineExceeded && ctx.Err() == nil) {
				if deadline.IsZero() || !d.clock().Before(deadline) {
					return nil, nil
				}
				continue
			}
			if status.Code(err) == codes.NotFound {
				return nil, queueNotFoundErr(queueName)
			}
			return nil, err
		}
		out = out[:0]
		bufferedAny := false
		batchUnlockedGroups := make(map[string]bool)
		var newlyBuffered []*pubsubpb.ReceivedMessage
		for _, rm := range r.ReceivedMessages {
			if rm.Message == nil {
				continue
			}
			if meta.Fifo && rm.Message.OrderingKey != "" {
				sqsMsgID := rm.Message.MessageId
				if customID := rm.Message.Attributes["_sqs_id"]; customID != "" {
					sqsMsgID = customID
				}
				action := d.classifyFIFOArrivalForBatch(meta.SubName, rm.Message.OrderingKey, sqsMsgID, rm, batchUnlockedGroups)
				switch action {
				case fifoArrivalAlreadyAcked:
					_ = d.subAdmin.Acknowledge(d.withAuditContext(ctx), &pubsubpb.AcknowledgeRequest{
						Subscription: d.fullSub(meta.SubName),
						AckIds:       []string{rm.AckId},
					})
					continue
				case fifoArrivalBuffered:
					newlyBuffered = append(newlyBuffered, rm)
					continue
				case fifoArrivalBusy:
					_ = d.ModifyAckDeadline(ctx, meta.SubName, rm.AckId, 0)
					continue
				case fifoArrivalDeliver:
					if len(out) >= maxMessages {
						d.releaseGroupLeaseDirect(meta.SubName, rm.Message.OrderingKey, rm.AckId)
						_ = d.ModifyAckDeadline(ctx, meta.SubName, rm.AckId, 0)
						continue
					}
				}
			}
			if len(out) >= maxMessages {
				_ = d.ModifyAckDeadline(ctx, meta.SubName, rm.AckId, 0)
				continue
			}
			out = append(out, d.toReceivedMsg(meta.SubName, rm))
		}
		var poppedAckIDs map[string]bool
		if meta.Fifo && len(out) < maxMessages {
			if ready := d.popReadyBufferedFIFO(meta.SubName, maxMessages-len(out)); len(ready) > 0 {
				poppedAckIDs = make(map[string]bool, len(ready))
				for _, rm := range ready {
					poppedAckIDs[rm.AckId] = true
					out = append(out, d.toReceivedMsg(meta.SubName, rm))
				}
			}
		}
		for _, rm := range newlyBuffered {
			if poppedAckIDs[rm.AckId] {
				continue
			}
			bufferedAny = true
			_ = d.subAdmin.ModifyAckDeadline(d.withAuditContext(ctx), &pubsubpb.ModifyAckDeadlineRequest{
				Subscription:       d.fullSub(meta.SubName),
				AckIds:             []string{rm.AckId},
				AckDeadlineSeconds: 30,
			})
		}
		if len(out) > 0 {
			break
		}
		if deadline.IsZero() {
			if bufferedAny && zeroWaitBufferedTries < 3 {
				zeroWaitBufferedTries++
				continue
			}
			break
		}
		rem := deadline.Sub(d.clock())
		if rem <= 0 {
			return nil, nil
		}
		sleepDur := 50 * time.Millisecond
		if bufferedAny {
			sleepDur = 5 * time.Millisecond
		}
		if rem < sleepDur {
			sleepDur = rem
		}
		timer := time.NewTimer(sleepDur)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
	return out, nil
}

type fifoArrivalAction int

const (
	fifoArrivalDeliver fifoArrivalAction = iota
	fifoArrivalBuffered
	fifoArrivalBusy
	fifoArrivalAlreadyAcked
)

func (d *PubSubDriver) bufferFIFOMessageLocked(subName, orderingKey, sqsMsgID string, rm *pubsubpb.ReceivedMessage) {
	if d.fifoBuffered == nil {
		d.fifoBuffered = make(map[string]map[string]map[string]*pubsubpb.ReceivedMessage)
	}
	if d.fifoBuffered[subName] == nil {
		d.fifoBuffered[subName] = make(map[string]map[string]*pubsubpb.ReceivedMessage)
	}
	if d.fifoBuffered[subName][orderingKey] == nil {
		d.fifoBuffered[subName][orderingKey] = make(map[string]*pubsubpb.ReceivedMessage)
	}
	d.fifoBuffered[subName][orderingKey][sqsMsgID] = rm
}

func (d *PubSubDriver) classifyFIFOArrival(subName, orderingKey, sqsMsgID string, rm *pubsubpb.ReceivedMessage) fifoArrivalAction {
	return d.classifyFIFOArrivalForBatch(subName, orderingKey, sqsMsgID, rm, nil)
}

func (d *PubSubDriver) classifyFIFOArrivalForBatch(subName, orderingKey, sqsMsgID string, rm *pubsubpb.ReceivedMessage, batchUnlockedGroups map[string]bool) fifoArrivalAction {
	d.stateMu.Lock()
	defer d.stateMu.Unlock()

	q := d.fifoOrder[subName][orderingKey]
	inQueue := false
	for _, id := range q {
		if id == sqsMsgID {
			inQueue = true
			break
		}
	}
	if !inQueue {
		if _, seen := d.fifoSeen[subName][sqsMsgID]; seen {
			return fifoArrivalAlreadyAcked
		}
		if len(q) > 0 {
			// Unknown (e.g. external Stage 3) message while tracked head is uncommitted: hold behind head.
			return fifoArrivalBusy
		}
		now := d.clock()
		if (batchUnlockedGroups == nil || !batchUnlockedGroups[orderingKey]) && d.isGroupInFlightLocked(subName, orderingKey, now) {
			return fifoArrivalBusy
		}
		if batchUnlockedGroups != nil {
			batchUnlockedGroups[orderingKey] = true
		}
		d.addGroupLeaseLocked(subName, orderingKey, rm.AckId, now)
		return fifoArrivalDeliver
	}

	if batchUnlockedGroups != nil {
		d.bufferFIFOMessageLocked(subName, orderingKey, sqsMsgID, rm)
		return fifoArrivalBuffered
	}

	if len(q) > 0 && sqsMsgID != q[0] {
		d.bufferFIFOMessageLocked(subName, orderingKey, sqsMsgID, rm)
		return fifoArrivalBuffered
	}

	if !d.tryAcquireGroupLeaseLocked(subName, orderingKey, rm.AckId) {
		return fifoArrivalBusy
	}
	return fifoArrivalDeliver
}

func (d *PubSubDriver) pruneExpiredGroupLeasesLocked(subName, orderingKey string, now time.Time) {
	groups := d.inFlightGroups[subName]
	if groups == nil {
		return
	}
	leases := groups[orderingKey]
	if len(leases) == 0 {
		delete(groups, orderingKey)
		return
	}
	for ackID, lease := range leases {
		if !now.Before(lease.expiresAt) {
			delete(leases, ackID)
		}
	}
	if len(leases) == 0 {
		delete(groups, orderingKey)
	}
}

func (d *PubSubDriver) isGroupInFlightLocked(subName, orderingKey string, now time.Time) bool {
	if orderingKey == "" {
		return false
	}
	d.pruneExpiredGroupLeasesLocked(subName, orderingKey, now)
	return len(d.inFlightGroups[subName][orderingKey]) > 0
}

func (d *PubSubDriver) addGroupLeaseLocked(subName, orderingKey, ackID string, now time.Time) {
	if orderingKey == "" || ackID == "" {
		return
	}
	if d.inFlightGroups == nil {
		d.inFlightGroups = make(map[string]map[string]map[string]psGroupLease)
	}
	groups := d.inFlightGroups[subName]
	if groups == nil {
		groups = make(map[string]map[string]psGroupLease)
		d.inFlightGroups[subName] = groups
	}
	leases := groups[orderingKey]
	if leases == nil {
		leases = make(map[string]psGroupLease)
		groups[orderingKey] = leases
	}
	leases[ackID] = psGroupLease{
		ackID:     ackID,
		expiresAt: now.Add(30 * time.Second),
	}
}

func (d *PubSubDriver) tryAcquireGroupLease(subName, orderingKey, ackID string) bool {
	if orderingKey == "" {
		return true
	}
	d.stateMu.Lock()
	defer d.stateMu.Unlock()
	return d.tryAcquireGroupLeaseLocked(subName, orderingKey, ackID)
}

func (d *PubSubDriver) tryAcquireGroupLeaseLocked(subName, orderingKey, ackID string) bool {
	if orderingKey == "" {
		return true
	}
	now := d.clock()
	d.pruneExpiredGroupLeasesLocked(subName, orderingKey, now)
	for id := range d.inFlightGroups[subName][orderingKey] {
		if id != ackID {
			return false
		}
	}
	d.addGroupLeaseLocked(subName, orderingKey, ackID, now)
	return true
}

func (d *PubSubDriver) extendGroupLeaseByAck(subName, ackID string, deadline time.Duration) {
	d.stateMu.Lock()
	defer d.stateMu.Unlock()
	meta, ok := d.ackMeta[subName+"\x00"+ackID]
	if !ok || meta.orderingKey == "" {
		return
	}
	if groups := d.inFlightGroups[subName]; groups != nil {
		if leases := groups[meta.orderingKey]; leases != nil {
			if cur, exists := leases[ackID]; exists {
				cur.expiresAt = d.clock().Add(deadline)
				leases[ackID] = cur
			}
		}
	}
}

func (d *PubSubDriver) releaseGroupLeaseDirect(subName, orderingKey, ackID string) {
	if orderingKey == "" || ackID == "" {
		return
	}
	d.stateMu.Lock()
	defer d.stateMu.Unlock()
	if groups := d.inFlightGroups[subName]; groups != nil {
		if leases := groups[orderingKey]; leases != nil {
			delete(leases, ackID)
			if len(leases) == 0 {
				delete(groups, orderingKey)
			}
		}
	}
}

func (d *PubSubDriver) releaseGroupLeaseByAck(subName, ackID string) {
	d.stateMu.Lock()
	defer d.stateMu.Unlock()
	key := subName + "\x00" + ackID
	if meta, ok := d.ackMeta[key]; ok {
		if meta.orderingKey != "" {
			if groups := d.inFlightGroups[subName]; groups != nil {
				if leases := groups[meta.orderingKey]; leases != nil {
					delete(leases, ackID)
					if len(leases) == 0 {
						delete(groups, meta.orderingKey)
					}
				}
			}
		}
		return
	}
	if groups := d.inFlightGroups[subName]; groups != nil {
		for orderingKey, leases := range groups {
			if _, exists := leases[ackID]; exists {
				delete(leases, ackID)
				if len(leases) == 0 {
					delete(groups, orderingKey)
				}
			}
		}
	}
}

func (d *PubSubDriver) recordDeliveryAttempt(subName, psMsgID, sqsMsgID, ackID, orderingKey string) int {
	d.stateMu.Lock()
	defer d.stateMu.Unlock()
	if d.attempts == nil {
		d.attempts = make(map[string]int)
	}
	if d.ackMeta == nil {
		d.ackMeta = make(map[string]psAckMeta)
	}
	attKey := subName + "\x00" + psMsgID
	d.attempts[attKey]++
	attempt := d.attempts[attKey]
	d.ackMeta[subName+"\x00"+ackID] = psAckMeta{
		psMsgID:     psMsgID,
		sqsMsgID:    sqsMsgID,
		orderingKey: orderingKey,
	}
	return attempt
}

func (d *PubSubDriver) clearAckState(subName string, ackIDs ...string) {
	d.stateMu.Lock()
	defer d.stateMu.Unlock()
	for _, ackID := range ackIDs {
		key := subName + "\x00" + ackID
		if meta, ok := d.ackMeta[key]; ok {
			delete(d.attempts, subName+"\x00"+meta.psMsgID)
			if meta.orderingKey != "" {
				if groups := d.inFlightGroups[subName]; groups != nil {
					if leases := groups[meta.orderingKey]; leases != nil {
						delete(leases, ackID)
						if len(leases) == 0 {
							delete(groups, meta.orderingKey)
						}
					}
				}
				if meta.sqsMsgID != "" {
					d.removeFIFOOrderLocked(subName, meta.orderingKey, meta.sqsMsgID)
				}
			}
			delete(d.ackMeta, key)
		}
	}
}

func (d *PubSubDriver) Acknowledge(ctx context.Context, subName string, ackIDs ...string) error {
	if len(ackIDs) == 0 {
		return nil
	}
	err := d.subAdmin.Acknowledge(d.withAuditContext(ctx), &pubsubpb.AcknowledgeRequest{
		Subscription: d.fullSub(subName),
		AckIds:       ackIDs,
	})
	if err != nil {
		if status.Code(err) == codes.InvalidArgument || status.Code(err) == codes.NotFound {
			// SQS DeleteMessage is idempotent for expired/already-deleted ack IDs.
			d.clearAckState(subName, ackIDs...)
			return nil
		}
		return err
	}
	d.clearAckState(subName, ackIDs...)
	return nil
}

func (d *PubSubDriver) ModifyAckDeadline(ctx context.Context, subName, ackID string, deadline time.Duration) error {
	var secs int32
	if deadline > 0 {
		d.extendGroupLeaseByAck(subName, ackID, deadline)
		secs = int32(math.Ceil(deadline.Seconds()))
		if secs < 1 {
			secs = 1
		}
		if secs > 600 {
			secs = 600
		}
	} else {
		d.releaseGroupLeaseByAck(subName, ackID)
	}
	return d.subAdmin.ModifyAckDeadline(d.withAuditContext(ctx), &pubsubpb.ModifyAckDeadlineRequest{
		Subscription:       d.fullSub(subName),
		AckIds:             []string{ackID},
		AckDeadlineSeconds: secs,
	})
}

func (d *PubSubDriver) SeekQueue(ctx context.Context, queueName string, target time.Time) error {
	meta, ok := d.GetQueue(ctx, queueName)
	if !ok {
		return queueNotFoundErr(queueName)
	}
	d.clearSubRuntimeState(meta.SubName)
	_, err := d.subAdmin.Seek(d.withAuditContext(ctx), &pubsubpb.SeekRequest{
		Subscription: d.fullSub(meta.SubName),
		Target:       &pubsubpb.SeekRequest_Time{Time: timestamppb.New(target.UTC())},
	})
	return err
}

func (d *PubSubDriver) TopicExists(_ context.Context, topicName string) bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	_, ok := d.topics[topicName]
	return ok
}

func (d *PubSubDriver) GetTopic(_ context.Context, topicName string) (TopicMeta, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	t, ok := d.topics[topicName]
	if !ok {
		return TopicMeta{}, false
	}
	cp := t
	cp.Tags = maps.Clone(t.Tags)
	return cp, true
}

func (d *PubSubDriver) ListTopics(_ context.Context) ([]TopicMeta, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	out := make([]TopicMeta, 0, len(d.topics))
	for _, t := range d.topics {
		cp := t
		cp.Tags = maps.Clone(t.Tags)
		out = append(out, cp)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (d *PubSubDriver) CreateTopic(ctx context.Context, seed TopicSeed, tags map[string]string) (TopicMeta, error) {
	meta := d.registerTopicMetaLocal(seed, tags)
	_, err := d.topicAdmin.CreateTopic(d.withAuditContext(ctx), &pubsubpb.Topic{Name: d.fullTopic(meta.TopicName)})
	if err != nil && status.Code(err) != codes.AlreadyExists {
		return TopicMeta{}, err
	}
	return meta, nil
}

func (d *PubSubDriver) SetTopicAttributes(_ context.Context, topicName, attrName, attrVal string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	t, ok := d.topics[topicName]
	if !ok {
		return topicNotFoundErr(topicName)
	}
	if attrName == "DisplayName" {
		t.DisplayName = attrVal
		d.topics[topicName] = t
	}
	return nil
}

func (d *PubSubDriver) DeleteTopic(ctx context.Context, topicName string) error {
	d.mu.Lock()
	meta, ok := d.topics[topicName]
	if !ok {
		d.mu.Unlock()
		return topicNotFoundErr(topicName)
	}
	for _, s := range d.subs[topicName] {
		delete(d.subARN, s.ARN)
	}
	delete(d.subs, topicName)
	delete(d.topics, topicName)
	d.mu.Unlock()

	err := d.topicAdmin.DeleteTopic(d.withAuditContext(ctx), &pubsubpb.DeleteTopicRequest{Topic: d.fullTopic(meta.TopicName)})
	if status.Code(err) == codes.NotFound {
		return nil
	}
	return err
}

func (d *PubSubDriver) PublishToTopic(ctx context.Context, topicName string, subject string, req PublishReq, userAttrs map[string]MessageAttribute) (string, error) {
	d.mu.RLock()
	meta, ok := d.topics[topicName]
	subs := append([]SubscriptionMeta(nil), d.subs[topicName]...)
	d.mu.RUnlock()
	if !ok {
		return "", topicNotFoundErr(topicName)
	}

	msgID := uuid.NewString()
	// Publish onto the SNS Pub/Sub topic for native Stage 3 consumers.
	_, err := d.topicAdmin.Publish(d.withAuditContext(ctx), &pubsubpb.PublishRequest{
		Topic: d.fullTopic(meta.TopicName),
		Messages: []*pubsubpb.PubsubMessage{
			{
				Data:        []byte(req.Body),
				Attributes:  maps.Clone(req.Attributes),
				OrderingKey: req.OrderingKey,
			},
		},
	})
	if err != nil {
		return "", err
	}

	topicARN := fmt.Sprintf("arn:aws:sns:%s:%s:%s", d.cfg.AWSRegion, d.cfg.AWSAccountID, topicName)
	now := d.clock().UTC()
	for _, sub := range subs {
		if sub.PendingConfirm || sub.QueueName == "" {
			continue
		}
		if sub.Filter != nil && !sub.Filter.Match(req.Body, userAttrs) {
			continue
		}
		body := req.Body
		attrs := maps.Clone(req.Attributes)
		if !sub.RawMessageDelivery {
			body = buildSNSEnvelopeJSON(msgID, topicARN, subject, req.Body, userAttrs, now)
			wrappedAttrs := make(map[string]string)
			for k, v := range attrs {
				if IsInternalAttribute(k) {
					wrappedAttrs[k] = v
				}
			}
			attrs = wrappedAttrs
		}
		if _, err := d.PublishToQueue(ctx, sub.QueueName, PublishReq{
			Body:         body,
			Attributes:   attrs,
			OrderingKey:  req.OrderingKey,
			PreMessageID: msgID,
		}); err != nil {
			return "", err
		}
	}
	return msgID, nil
}

func (d *PubSubDriver) Subscribe(_ context.Context, topicName, proto, endpoint string, attrs map[string]string) (SubscriptionMeta, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.topics[topicName]; !ok {
		return SubscriptionMeta{}, topicNotFoundErr(topicName)
	}
	qName := extractQueueNameFromEndpoint(endpoint)
	rawDelivery := true
	if v, ok := attrs["RawMessageDelivery"]; ok {
		rawDelivery = strings.EqualFold(v, "true")
	}
	fpJSON := attrs["FilterPolicy"]
	fpScope := attrs["FilterPolicyScope"]
	fp, err := ParseFilterPolicy(fpJSON, fpScope)
	if err != nil {
		return SubscriptionMeta{}, invalidParamErr(err.Error())
	}
	subARN := fmt.Sprintf("arn:aws:sns:%s:%s:%s:%s", d.cfg.AWSRegion, d.cfg.AWSAccountID, topicName, uuid.NewString())
	meta := SubscriptionMeta{
		ARN:                subARN,
		TopicName:          topicName,
		Protocol:           strings.ToLower(proto),
		Endpoint:           endpoint,
		QueueName:          qName,
		RawMessageDelivery: rawDelivery,
		FilterPolicyJSON:   fpJSON,
		FilterPolicyScope:  fpScope,
		Filter:             fp,
		PendingConfirm:     strings.EqualFold(proto, "http") || strings.EqualFold(proto, "https") || strings.EqualFold(proto, "email") || strings.EqualFold(proto, "email-json"),
	}
	if meta.PendingConfirm {
		secret := d.confirmSecret()
		if _, err := issueConfirmToken(secret, d.cfg.ConfirmTokenTTL, d.clock, &meta); err != nil {
			return SubscriptionMeta{}, err
		}
	}
	d.subs[topicName] = append(d.subs[topicName], meta)
	d.subARN[subARN] = meta
	return meta, nil
}

func (d *PubSubDriver) confirmSecret() []byte {
	if len(d.cfg.ConfirmTokenSecret) > 0 {
		return d.cfg.ConfirmTokenSecret
	}
	d.cfg.ConfirmTokenSecret = loadHMACKey("")
	return d.cfg.ConfirmTokenSecret
}

func (d *PubSubDriver) ConfirmSubscription(_ context.Context, topicName, token string) (SubscriptionMeta, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.topics[topicName]; !ok {
		return SubscriptionMeta{}, topicNotFoundErr(topicName)
	}
	subs := d.subs[topicName]
	if len(subs) == 0 {
		return SubscriptionMeta{}, subscriptionNotFoundErr(topicName)
	}
	idx, err := verifyAndConsumeConfirmToken(d.cfg.ConfirmTokenSecret, d.clock, topicName, token, subs)
	if err != nil {
		return SubscriptionMeta{}, err
	}
	subs[idx].PendingConfirm = false
	subs[idx].hasConfirmToken = false
	clear(subs[idx].confirmTokenHash[:])
	subs[idx].ConfirmToken = ""
	d.subARN[subs[idx].ARN] = subs[idx]
	return subs[idx], nil
}

func (d *PubSubDriver) Unsubscribe(_ context.Context, subARN string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	meta, ok := d.subARN[subARN]
	if !ok {
		return subscriptionNotFoundErr(subARN)
	}
	delete(d.subARN, subARN)
	list := d.subs[meta.TopicName]
	for i, s := range list {
		if s.ARN == subARN {
			d.subs[meta.TopicName] = append(list[:i], list[i+1:]...)
			break
		}
	}
	return nil
}

func (d *PubSubDriver) GetSubscription(_ context.Context, subARN string) (SubscriptionMeta, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	meta, ok := d.subARN[subARN]
	return meta, ok
}

func (d *PubSubDriver) SetSubscriptionAttributes(_ context.Context, subARN, attrName, attrVal string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	meta, ok := d.subARN[subARN]
	if !ok {
		return subscriptionNotFoundErr(subARN)
	}
	switch attrName {
	case "RawMessageDelivery":
		meta.RawMessageDelivery = strings.EqualFold(attrVal, "true")
	case "FilterPolicy":
		fp, err := ParseFilterPolicy(attrVal, meta.FilterPolicyScope)
		if err != nil {
			return invalidParamErr(err.Error())
		}
		meta.FilterPolicyJSON = attrVal
		meta.Filter = fp
	case "FilterPolicyScope":
		fp, err := ParseFilterPolicy(meta.FilterPolicyJSON, attrVal)
		if err != nil {
			return invalidParamErr(err.Error())
		}
		meta.FilterPolicyScope = attrVal
		meta.Filter = fp
	}
	d.subARN[subARN] = meta
	list := d.subs[meta.TopicName]
	for i, s := range list {
		if s.ARN == subARN {
			list[i] = meta
			break
		}
	}
	return nil
}

func (d *PubSubDriver) ListSubscriptions(_ context.Context, topicName string) ([]SubscriptionMeta, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if topicName == "" {
		out := make([]SubscriptionMeta, 0, len(d.subARN))
		for _, s := range d.subARN {
			out = append(out, s)
		}
		sort.Slice(out, func(i, j int) bool { return out[i].ARN < out[j].ARN })
		return out, nil
	}
	if _, ok := d.topics[topicName]; !ok {
		return nil, topicNotFoundErr(topicName)
	}
	return append([]SubscriptionMeta(nil), d.subs[topicName]...), nil
}

func (d *PubSubDriver) TagResource(_ context.Context, arn string, tags map[string]string) error {
	topicName := extractTopicNameFromARN(arn)
	d.mu.Lock()
	defer d.mu.Unlock()
	t, ok := d.topics[topicName]
	if !ok {
		return topicNotFoundErr(topicName)
	}
	if t.Tags == nil {
		t.Tags = make(map[string]string)
	}
	maps.Copy(t.Tags, tags)
	d.topics[topicName] = t
	return nil
}

func (d *PubSubDriver) UntagResource(_ context.Context, arn string, keys []string) error {
	topicName := extractTopicNameFromARN(arn)
	d.mu.Lock()
	defer d.mu.Unlock()
	t, ok := d.topics[topicName]
	if !ok {
		return topicNotFoundErr(topicName)
	}
	for _, k := range keys {
		delete(t.Tags, k)
	}
	d.topics[topicName] = t
	return nil
}

func (d *PubSubDriver) ListTagsForResource(_ context.Context, arn string) (map[string]string, error) {
	topicName := extractTopicNameFromARN(arn)
	d.mu.RLock()
	defer d.mu.RUnlock()
	t, ok := d.topics[topicName]
	if !ok {
		return nil, topicNotFoundErr(topicName)
	}
	return maps.Clone(t.Tags), nil
}

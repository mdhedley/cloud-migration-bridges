package sqssns

import (
	"context"
	"fmt"
	"maps"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
)

type memMessage struct {
	id              string
	body            string
	attrs           map[string]string
	orderingKey     string
	publishTime     time.Time
	visibleAt       time.Time
	deliveryAttempt int
	ackID           string
	inFlight        bool
	inFlightUntil   time.Time
}

type memQueue struct {
	meta       QueueMeta
	messages   []*memMessage
	inFlight   map[string]*memMessage // ackID -> msg
	delayed    map[string]*time.Timer
	wakeTimers map[string]*time.Timer
	purgedAt   time.Time
	notifyCh   chan struct{}
}

// MemoryDriver is a Dockerless Pub/Sub-faithful backing store for 03-aws-sqs-sns.
type MemoryDriver struct {
	cfg    Config
	tasks  *CloudTasksClient
	clock  func() time.Time
	mu     sync.Mutex
	closed bool

	queues map[string]*memQueue
	bySub  map[string]*memQueue // subName -> memQueue
	topics map[string]TopicMeta
	subs   map[string][]SubscriptionMeta // topicName -> subs
	subARN map[string]SubscriptionMeta   // subARN -> meta
	msgSeq atomic.Uint64
}

// NewMemoryDriver initializes a MemoryDriver seeded with cfg.SeedQueues and cfg.SeedTopics.
func NewMemoryDriver(cfg Config) (*MemoryDriver, error) {
	var tasks *CloudTasksClient
	if cfg.EnableCloudTasks && cfg.MockGCPEndpoint != "" {
		tasks = NewCloudTasksClient(cfg.MockGCPEndpoint, cfg.GCPProjectID, cfg.GCPRegion)
	}
	d := &MemoryDriver{
		cfg:    cfg,
		tasks:  tasks,
		clock:  time.Now,
		queues: make(map[string]*memQueue),
		bySub:  make(map[string]*memQueue),
		topics: make(map[string]TopicMeta),
		subs:   make(map[string][]SubscriptionMeta),
		subARN: make(map[string]SubscriptionMeta),
	}
	for _, q := range cfg.SeedQueues {
		if _, err := d.CreateQueue(context.Background(), q, nil); err != nil {
			return nil, err
		}
	}
	for _, t := range cfg.SeedTopics {
		if _, err := d.CreateTopic(context.Background(), t, nil); err != nil {
			return nil, err
		}
	}
	return d, nil
}

func (d *MemoryDriver) BackendName() string { return "memory" }

func (d *MemoryDriver) HealthCheck(context.Context) error { return nil }

func (d *MemoryDriver) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil
	}
	d.closed = true
	for _, q := range d.queues {
		for id, tm := range q.delayed {
			tm.Stop()
			delete(q.delayed, id)
		}
		for id, tm := range q.wakeTimers {
			tm.Stop()
			delete(q.wakeTimers, id)
		}
	}
	return nil
}

func (d *MemoryDriver) QueueExists(_ context.Context, queueName string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	_, ok := d.queues[queueName]
	return ok
}

func (d *MemoryDriver) GetQueue(_ context.Context, queueName string) (QueueMeta, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	q, ok := d.queues[queueName]
	if !ok {
		return QueueMeta{}, false
	}
	return cloneQueueMeta(q.meta), true
}

func (d *MemoryDriver) ListQueues(_ context.Context, prefix string) ([]QueueMeta, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]QueueMeta, 0, len(d.queues))
	for name, q := range d.queues {
		if prefix == "" || strings.HasPrefix(name, prefix) {
			out = append(out, cloneQueueMeta(q.meta))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (d *MemoryDriver) ListDeadLetterSourceQueues(_ context.Context, dlqName string) ([]QueueMeta, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.queues[dlqName]; !ok {
		return nil, queueNotFoundErr(dlqName)
	}
	var out []QueueMeta
	for _, q := range d.queues {
		if q.meta.RedrivePolicy != nil && q.meta.RedrivePolicy.DeadLetterTarget == dlqName {
			out = append(out, cloneQueueMeta(q.meta))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (d *MemoryDriver) CreateQueue(_ context.Context, seed QueueSeed, tags map[string]string) (QueueMeta, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if existing, ok := d.queues[seed.Name]; ok {
		return cloneQueueMeta(existing.meta), nil
	}
	vis := seed.VisibilityTimeoutSeconds
	if vis <= 0 {
		vis = DefaultVisibilitySecs
	}
	ret := seed.MessageRetentionSeconds
	if ret <= 0 {
		ret = DefaultRetentionSecs
	}
	fifo := seed.Fifo || strings.HasSuffix(seed.Name, ".fifo")
	meta := QueueMeta{
		Name:                      seed.Name,
		ShortID:                   sanitizeSubShortID(seed.Name),
		TopicName:                 "sqs-" + seed.Name,
		SubName:                   "sqs-" + seed.Name + "-sub",
		Fifo:                      fifo,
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
	mq := &memQueue{
		meta:       meta,
		inFlight:   make(map[string]*memMessage),
		delayed:    make(map[string]*time.Timer),
		wakeTimers: make(map[string]*time.Timer),
		notifyCh:   make(chan struct{}, 1),
	}
	d.queues[seed.Name] = mq
	d.bySub[meta.SubName] = mq
	return cloneQueueMeta(meta), nil
}

func (d *MemoryDriver) SetQueueAttributes(_ context.Context, queueName string, attrs map[string]string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	q, ok := d.queues[queueName]
	if !ok {
		return queueNotFoundErr(queueName)
	}
	return applyQueueAttributes(&q.meta, attrs)
}

func (d *MemoryDriver) DeleteQueue(_ context.Context, queueName string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	q, ok := d.queues[queueName]
	if !ok {
		return queueNotFoundErr(queueName)
	}
	for id, tm := range q.delayed {
		tm.Stop()
		delete(q.delayed, id)
	}
	for id, tm := range q.wakeTimers {
		tm.Stop()
		delete(q.wakeTimers, id)
	}
	delete(d.bySub, q.meta.SubName)
	delete(d.queues, queueName)
	return nil
}

func (d *MemoryDriver) TagQueue(_ context.Context, queueName string, tags map[string]string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	q, ok := d.queues[queueName]
	if !ok {
		return queueNotFoundErr(queueName)
	}
	if q.meta.Tags == nil {
		q.meta.Tags = make(map[string]string)
	}
	maps.Copy(q.meta.Tags, tags)
	return nil
}

func (d *MemoryDriver) UntagQueue(_ context.Context, queueName string, keys []string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	q, ok := d.queues[queueName]
	if !ok {
		return queueNotFoundErr(queueName)
	}
	for _, k := range keys {
		delete(q.meta.Tags, k)
	}
	return nil
}

func (d *MemoryDriver) ListQueueTags(_ context.Context, queueName string) (map[string]string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	q, ok := d.queues[queueName]
	if !ok {
		return nil, queueNotFoundErr(queueName)
	}
	return maps.Clone(q.meta.Tags), nil
}

func (d *MemoryDriver) ApproximateDepth(_ context.Context, queueName string) (visible, inFlight, delayed int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	q, ok := d.queues[queueName]
	if !ok {
		return 0, 0, 0
	}
	now := d.clock()
	for _, m := range q.messages {
		if m.inFlight && now.Before(m.inFlightUntil) {
			inFlight++
		} else if m.visibleAt.After(now) {
			delayed++
		} else {
			visible++
		}
	}
	delayed += len(q.delayed)
	return visible, inFlight, delayed
}

func (d *MemoryDriver) PublishToQueue(ctx context.Context, queueName string, req PublishReq) (string, error) {
	msgID := req.PreMessageID
	if msgID == "" {
		_ = d.msgSeq.Add(1)
		msgID = uuid.NewString()
	}

	d.mu.Lock()
	q, ok := d.queues[queueName]
	if !ok {
		d.mu.Unlock()
		return "", queueNotFoundErr(queueName)
	}
	topicFull := fmt.Sprintf("projects/%s/topics/%s", d.cfg.GCPProjectID, q.meta.TopicName)
	d.mu.Unlock()

	attrsCopy := maps.Clone(req.Attributes)
	if attrsCopy == nil {
		attrsCopy = make(map[string]string)
	}

	if req.Delay > 0 {
		if d.tasks != nil {
			attrsWithID := maps.Clone(attrsCopy)
			attrsWithID["_sqs_id"] = msgID
			_, err := d.tasks.EnqueueDelayedPublish(ctx, topicFull, []byte(req.Body), attrsWithID, req.OrderingKey, d.clock().Add(req.Delay))
			if err != nil {
				return "", err
			}
		}
		d.mu.Lock()
		if q, ok := d.queues[queueName]; ok && !d.closed {
			if q.meta.Fifo && d.tasks == nil {
				// Keep delayed FIFO messages in q.messages in arrival order with visibleAt so
				// PullQueue's visibleAt.After(now) check blocks later messages in the same group.
				now := d.clock()
				q.messages = append(q.messages, &memMessage{
					id:          msgID,
					body:        req.Body,
					attrs:       attrsCopy,
					orderingKey: req.OrderingKey,
					publishTime: now.UTC(),
					visibleAt:   now.Add(req.Delay),
				})
				timerID := uuid.NewString()
				if q.wakeTimers == nil {
					q.wakeTimers = make(map[string]*time.Timer)
				}
				var tm *time.Timer
				tm = time.AfterFunc(req.Delay, func() {
					d.mu.Lock()
					defer d.mu.Unlock()
					if d.closed {
						return
					}
					curQ, exists := d.queues[queueName]
					if !exists {
						return
					}
					delete(curQ.wakeTimers, timerID)
					signalNotify(curQ.notifyCh)
				})
				q.wakeTimers[timerID] = tm
			} else {
				timerID := uuid.NewString()
				publishedAt := d.clock()
				var tm *time.Timer
				tm = time.AfterFunc(req.Delay, func() {
					d.mu.Lock()
					defer d.mu.Unlock()
					if d.closed {
						return
					}
					curQ, exists := d.queues[queueName]
					if !exists {
						return
					}
					delete(curQ.delayed, timerID)
					if !curQ.purgedAt.IsZero() && !publishedAt.After(curQ.purgedAt) {
						return
					}
					curQ.messages = append(curQ.messages, &memMessage{
						id:          msgID,
						body:        req.Body,
						attrs:       attrsCopy,
						orderingKey: req.OrderingKey,
						publishTime: d.clock().UTC(),
						visibleAt:   d.clock(),
					})
					signalNotify(curQ.notifyCh)
				})
				q.delayed[timerID] = tm
			}
		}
		d.mu.Unlock()
		return msgID, nil
	}

	d.mu.Lock()
	q, ok = d.queues[queueName]
	if !ok {
		d.mu.Unlock()
		return "", queueNotFoundErr(queueName)
	}
	now := d.clock()
	q.messages = append(q.messages, &memMessage{
		id:          msgID,
		body:        req.Body,
		attrs:       attrsCopy,
		orderingKey: req.OrderingKey,
		publishTime: now.UTC(),
		visibleAt:   now,
	})
	signalNotify(q.notifyCh)
	d.mu.Unlock()
	return msgID, nil
}

func (d *MemoryDriver) PullQueue(ctx context.Context, queueName string, maxMessages int, wait time.Duration) ([]ReceivedMsg, error) {
	if maxMessages <= 0 {
		maxMessages = 1
	}
	deadline := d.clock().Add(wait)
	for {
		d.mu.Lock()
		q, ok := d.queues[queueName]
		if !ok {
			d.mu.Unlock()
			return nil, queueNotFoundErr(queueName)
		}
		now := d.clock()
		// Reclaim expired in-flight messages.
		for ackID, m := range q.inFlight {
			if !now.Before(m.inFlightUntil) {
				m.inFlight = false
				m.ackID = ""
				delete(q.inFlight, ackID)
			}
		}

		// Track ordering keys currently in-flight for FIFO queues.
		blockedGroups := make(map[string]bool)
		if q.meta.Fifo {
			for _, m := range q.inFlight {
				if m.orderingKey != "" {
					blockedGroups[m.orderingKey] = true
				}
			}
		}

		var pulled []ReceivedMsg
		for _, m := range q.messages {
			if len(pulled) >= maxMessages {
				break
			}
			if m.inFlight {
				continue
			}
			if m.visibleAt.After(now) {
				if q.meta.Fifo && m.orderingKey != "" {
					blockedGroups[m.orderingKey] = true
				}
				continue
			}
			if q.meta.Fifo && m.orderingKey != "" && blockedGroups[m.orderingKey] {
				continue
			}
			m.deliveryAttempt++
			m.inFlight = true
			// Default Pub/Sub ack deadline before ModifyAckDeadline is 10s (updated immediately by caller).
			m.inFlightUntil = now.Add(30 * time.Second)
			m.ackID = fmt.Sprintf("mem-ack-%s-%d", q.meta.ShortID, d.msgSeq.Add(1))
			q.inFlight[m.ackID] = m
			pulled = append(pulled, ReceivedMsg{
				MessageID:       m.id,
				AckID:           m.ackID,
				Body:            m.body,
				Attributes:      maps.Clone(m.attrs),
				OrderingKey:     m.orderingKey,
				PublishTime:     m.publishTime,
				DeliveryAttempt: m.deliveryAttempt,
			})
		}
		notifyCh := q.notifyCh
		d.mu.Unlock()

		if len(pulled) > 0 || wait <= 0 {
			return pulled, nil
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil, nil
		}
		timer := time.NewTimer(min(remaining, 100*time.Millisecond))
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

func (d *MemoryDriver) Acknowledge(_ context.Context, subName string, ackIDs ...string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	q, ok := d.bySub[subName]
	if !ok {
		return nil
	}
	for _, ackID := range ackIDs {
		m, exists := q.inFlight[ackID]
		if !exists {
			continue
		}
		delete(q.inFlight, ackID)
		for i, cur := range q.messages {
			if cur == m {
				q.messages = append(q.messages[:i], q.messages[i+1:]...)
				break
			}
		}
	}
	signalNotify(q.notifyCh)
	return nil
}

func (d *MemoryDriver) ModifyAckDeadline(_ context.Context, subName, ackID string, deadline time.Duration) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	q, ok := d.bySub[subName]
	if !ok {
		return nil
	}
	m, exists := q.inFlight[ackID]
	if !exists {
		return nil
	}
	now := d.clock()
	if deadline <= 0 {
		m.inFlight = false
		m.ackID = ""
		m.visibleAt = now
		delete(q.inFlight, ackID)
		signalNotify(q.notifyCh)
		return nil
	}
	m.inFlightUntil = now.Add(deadline)
	return nil
}

func (d *MemoryDriver) SeekQueue(_ context.Context, queueName string, target time.Time) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	q, ok := d.queues[queueName]
	if !ok {
		return queueNotFoundErr(queueName)
	}
	q.purgedAt = target
	kept := q.messages[:0]
	for _, m := range q.messages {
		if m.publishTime.After(target) {
			kept = append(kept, m)
		} else if m.ackID != "" {
			delete(q.inFlight, m.ackID)
		}
	}
	q.messages = kept
	for id, tm := range q.delayed {
		tm.Stop()
		delete(q.delayed, id)
	}
	for id, tm := range q.wakeTimers {
		tm.Stop()
		delete(q.wakeTimers, id)
	}
	return nil
}

func (d *MemoryDriver) TopicExists(_ context.Context, topicName string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	_, ok := d.topics[topicName]
	return ok
}

func (d *MemoryDriver) GetTopic(_ context.Context, topicName string) (TopicMeta, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	t, ok := d.topics[topicName]
	if !ok {
		return TopicMeta{}, false
	}
	cp := t
	cp.Tags = maps.Clone(t.Tags)
	return cp, true
}

func (d *MemoryDriver) ListTopics(_ context.Context) ([]TopicMeta, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]TopicMeta, 0, len(d.topics))
	for _, t := range d.topics {
		cp := t
		cp.Tags = maps.Clone(t.Tags)
		out = append(out, cp)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (d *MemoryDriver) CreateTopic(_ context.Context, seed TopicSeed, tags map[string]string) (TopicMeta, error) {
	d.mu.Lock()
	if existing, ok := d.topics[seed.Name]; ok {
		d.mu.Unlock()
		return existing, nil
	}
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
	d.topics[seed.Name] = meta
	d.mu.Unlock()

	for _, sub := range seed.Subscriptions {
		attrs := map[string]string{
			"RawMessageDelivery": strconv.FormatBool(sub.RawMessageDelivery),
		}
		if sub.FilterPolicyJSON != "" {
			attrs["FilterPolicy"] = sub.FilterPolicyJSON
		}
		if sub.FilterPolicyScope != "" {
			attrs["FilterPolicyScope"] = sub.FilterPolicyScope
		}
		if _, err := d.Subscribe(context.Background(), seed.Name, "sqs", sub.QueueName, attrs); err != nil {
			return TopicMeta{}, err
		}
	}
	return meta, nil
}

func (d *MemoryDriver) SetTopicAttributes(_ context.Context, topicName, attrName, attrVal string) error {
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

func (d *MemoryDriver) DeleteTopic(_ context.Context, topicName string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.topics[topicName]; !ok {
		return topicNotFoundErr(topicName)
	}
	for _, sub := range d.subs[topicName] {
		delete(d.subARN, sub.ARN)
	}
	delete(d.subs, topicName)
	delete(d.topics, topicName)
	return nil
}

func (d *MemoryDriver) PublishToTopic(ctx context.Context, topicName string, subject string, req PublishReq, userAttrs map[string]MessageAttribute) (string, error) {
	d.mu.Lock()
	if _, ok := d.topics[topicName]; !ok {
		d.mu.Unlock()
		return "", topicNotFoundErr(topicName)
	}
	subs := append([]SubscriptionMeta(nil), d.subs[topicName]...)
	d.mu.Unlock()

	msgID := uuid.NewString()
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
			// Keep only internal bridge attributes (such as ce-actorsubject) on wrapped envelope delivery.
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

func (d *MemoryDriver) Subscribe(_ context.Context, topicName, proto, endpoint string, attrs map[string]string) (SubscriptionMeta, error) {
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

	subID := uuid.NewString()
	subARN := fmt.Sprintf("arn:aws:sns:%s:%s:%s:%s", d.cfg.AWSRegion, d.cfg.AWSAccountID, topicName, subID)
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

func (d *MemoryDriver) confirmSecret() []byte {
	if len(d.cfg.ConfirmTokenSecret) > 0 {
		return d.cfg.ConfirmTokenSecret
	}
	d.cfg.ConfirmTokenSecret = loadHMACKey("")
	return d.cfg.ConfirmTokenSecret
}

func (d *MemoryDriver) ConfirmSubscription(_ context.Context, topicName, token string) (SubscriptionMeta, error) {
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

func (d *MemoryDriver) Unsubscribe(_ context.Context, subARN string) error {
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

func (d *MemoryDriver) GetSubscription(_ context.Context, subARN string) (SubscriptionMeta, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	meta, ok := d.subARN[subARN]
	return meta, ok
}

func (d *MemoryDriver) SetSubscriptionAttributes(_ context.Context, subARN, attrName, attrVal string) error {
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

func (d *MemoryDriver) ListSubscriptions(_ context.Context, topicName string) ([]SubscriptionMeta, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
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

func (d *MemoryDriver) TagResource(_ context.Context, arn string, tags map[string]string) error {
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

func (d *MemoryDriver) UntagResource(_ context.Context, arn string, keys []string) error {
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

func (d *MemoryDriver) ListTagsForResource(_ context.Context, arn string) (map[string]string, error) {
	topicName := extractTopicNameFromARN(arn)
	d.mu.Lock()
	defer d.mu.Unlock()
	t, ok := d.topics[topicName]
	if !ok {
		return nil, topicNotFoundErr(topicName)
	}
	return maps.Clone(t.Tags), nil
}

func signalNotify(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func cloneQueueMeta(q QueueMeta) QueueMeta {
	cp := q
	cp.Tags = maps.Clone(q.Tags)
	if q.RedrivePolicy != nil {
		rp := *q.RedrivePolicy
		cp.RedrivePolicy = &rp
	}
	return cp
}

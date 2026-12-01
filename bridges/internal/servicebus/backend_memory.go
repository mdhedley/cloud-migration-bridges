package servicebus

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
)

type memMessage struct {
	id              string
	seq             int64
	data            []byte
	attrs           map[string]string
	orderingKey     string
	publishTime     time.Time
	visibleAt       time.Time
	deliveryAttempt int
	inflight        bool
	ackID           string
	acked           bool
}

type memSub struct {
	name             string
	topic            string
	dlqTopic         string
	requiresSession  bool
	maxDeliveryCount int
	rules            []RuleMeta
	messages         []*memMessage
}

type memSessionLock struct {
	owner       string
	lockedUntil time.Time
	state       []byte
}

type memScheduledItem struct {
	seq      int64
	entity   string
	msg      Message
	timer    *time.Timer
	taskName string
	canceled bool
}

// MemoryDriver implements ServiceBusBackend purely in-memory for Dockerless testing & E2E.
type MemoryDriver struct {
	cfg   Config
	tasks *CloudTasksClient
	clock func() time.Time
	seq   atomic.Int64

	mu            sync.Mutex
	queues        map[string]QueueMeta
	topics        map[string]TopicMeta
	subs          map[string]*memSub           // subShort -> *memSub
	topicSubs     map[string][]string          // topicShort -> []subShort
	storageQueues map[string]StorageQueueMeta  // lower(acct/name) -> meta
	scheduled     map[int64]*memScheduledItem  // seq -> item
	deferred      map[string]map[int64]Message // entity -> seq -> Message
	peekBuf       map[string][]Message         // subShort -> recent messages
	sessions      map[string]*memSessionLock   // lower(entity + "\x00" + sid) -> lock/state
	sessionState  map[string][]byte            // lower(entity + "\x00" + sid) -> state
	dedupCache    map[string]map[string]time.Time
	closed        bool
}

var _ ServiceBusBackend = (*MemoryDriver)(nil)

// NewMemoryDriver initializes an in-memory ServiceBusBackend with optional seeded topology.
func NewMemoryDriver(cfg Config) (*MemoryDriver, error) {
	var tasks *CloudTasksClient
	if cfg.EnableCloudTasks || cfg.MockGCPEndpoint != "" {
		tasks = NewCloudTasksClient(cfg.MockGCPEndpoint, cfg.GCPProjectID, cfg.GCPRegion, cfg.CloudTasksQueueName)
	}
	d := &MemoryDriver{
		cfg:           cfg,
		tasks:         tasks,
		clock:         time.Now,
		queues:        make(map[string]QueueMeta),
		topics:        make(map[string]TopicMeta),
		subs:          make(map[string]*memSub),
		topicSubs:     make(map[string][]string),
		storageQueues: make(map[string]StorageQueueMeta),
		scheduled:     make(map[int64]*memScheduledItem),
		deferred:      make(map[string]map[int64]Message),
		peekBuf:       make(map[string][]Message),
		sessions:      make(map[string]*memSessionLock),
		sessionState:  make(map[string][]byte),
		dedupCache:    make(map[string]map[string]time.Time),
	}

	ctx := context.Background()
	for _, q := range cfg.SeedQueues {
		_, _ = d.EnsureQueue(ctx, q)
	}
	for _, t := range cfg.SeedTopics {
		_, _ = d.EnsureTopic(ctx, t)
	}
	for _, sq := range cfg.SeedStorageQueues {
		_, _ = d.EnsureStorageQueue(ctx, cfg.StorageAccountName, sq)
	}
	return d, nil
}

func (d *MemoryDriver) BackendName() string { return "pubsub" }

func (d *MemoryDriver) HealthCheck(context.Context) error { return nil }

func (d *MemoryDriver) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.closed = true
	for _, it := range d.scheduled {
		if it.timer != nil {
			it.timer.Stop()
		}
	}
	return nil
}

func (d *MemoryDriver) UpdateStorageQueueMessage(_ context.Context, _, _, subShort, ackID, newText string, hasBody, _ bool, deadline time.Duration) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	sub, ok := d.subs[subShort]
	if !ok {
		return nil
	}
	now := d.clock().UTC()
	for _, mm := range sub.messages {
		if mm.ackID == ackID && !mm.acked {
			if hasBody {
				if isStrictEnvelope(d.cfg.SchemaMode) {
					msg := decodePubSubToMessage(mm.data, mm.attrs, mm.id, mm.publishTime, mm.deliveryAttempt, mm.seq, mm.orderingKey)
					msg.Body = []byte(newText)
					data, attrs, _ := encodeMessageToPubSub(msg, d.cfg.SchemaMode)
					mm.data = data
					mm.attrs = attrs
				} else {
					mm.data = []byte(newText)
				}
			}
			if deadline <= 0 {
				mm.inflight = false
				mm.visibleAt = now
			} else {
				mm.inflight = true
				mm.visibleAt = now.Add(deadline)
			}
			return nil
		}
	}
	return nil
}

func (d *MemoryDriver) nextSeq() int64 {
	nowMicro := d.clock().UTC().UnixMicro()
	cnt := d.seq.Add(1) & 0xfff
	s := (nowMicro << 12) | cnt
	if s <= 0 {
		s = d.seq.Add(1)
	}
	return s
}

func (d *MemoryDriver) EnsureQueue(_ context.Context, seed QueueSeed) (QueueMeta, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	key := strings.ToLower(strings.TrimSpace(seed.Name))
	if existing, ok := d.queues[key]; ok {
		return existing, nil
	}
	lockDur := DefaultLockDuration
	if seed.LockDurationSeconds > 0 {
		lockDur = time.Duration(seed.LockDurationSeconds) * time.Second
	}
	maxDeliv := seed.MaxDeliveryCount
	if maxDeliv <= 0 {
		maxDeliv = 10
	}
	ttl := DefaultMessageTTL
	if seed.DefaultTTLSeconds > 0 {
		ttl = time.Duration(seed.DefaultTTLSeconds) * time.Second
	}
	dedupWin := 10 * time.Minute
	if seed.DuplicateWindowSeconds > 0 {
		dedupWin = time.Duration(seed.DuplicateWindowSeconds) * time.Second
	}
	target := ParseEntityTarget(seed.Name)
	meta := QueueMeta{
		Name:                       seed.Name,
		PubSubTopic:                target.TopicShort,
		PubSubSub:                  target.SubShort,
		DLQTopic:                   target.DLQTopic,
		DLQSub:                     target.DLQSub,
		RequiresSession:            seed.RequiresSession,
		LockDuration:               lockDur,
		MaxDeliveryCount:           maxDeliv,
		DefaultMessageTTL:          ttl,
		RequiresDuplicateDetection: seed.RequiresDuplicateDetection,
		DuplicateDetectionWindow:   dedupWin,
		CreatedAt:                  d.clock().UTC(),
	}
	d.queues[key] = meta
	d.ensureSubLocked(target.TopicShort, target.SubShort, target.DLQTopic, seed.RequiresSession, maxDeliv, nil)
	d.ensureSubLocked(target.DLQTopic, target.DLQSub, "", false, 1000, nil)
	return meta, nil
}

func (d *MemoryDriver) ensureSubLocked(topicShort, subShort, dlqTopic string, requiresSession bool, maxDeliv int, rules []RuleMeta) {
	if _, ok := d.subs[subShort]; ok {
		return
	}
	d.subs[subShort] = &memSub{
		name:             subShort,
		topic:            topicShort,
		dlqTopic:         dlqTopic,
		requiresSession:  requiresSession,
		maxDeliveryCount: maxDeliv,
		rules:            rules,
	}
	d.topicSubs[topicShort] = append(d.topicSubs[topicShort], subShort)
}

func (d *MemoryDriver) GetQueue(_ context.Context, name string) (QueueMeta, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	m, ok := d.queues[strings.ToLower(strings.TrimSpace(name))]
	return m, ok
}

func (d *MemoryDriver) QueueExists(ctx context.Context, name string) bool {
	_, ok := d.GetQueue(ctx, name)
	return ok
}

func (d *MemoryDriver) ListQueues(_ context.Context) []QueueMeta {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]QueueMeta, 0, len(d.queues))
	for _, q := range d.queues {
		out = append(out, q)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (d *MemoryDriver) DeleteQueue(_ context.Context, name string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	key := strings.ToLower(strings.TrimSpace(name))
	q, ok := d.queues[key]
	if !ok {
		return entityNotFoundErr(name)
	}
	delete(d.queues, key)
	delete(d.subs, q.PubSubSub)
	delete(d.subs, q.DLQSub)
	delete(d.topicSubs, q.PubSubTopic)
	delete(d.topicSubs, q.DLQTopic)
	return nil
}

func (d *MemoryDriver) EnsureTopic(ctx context.Context, seed TopicSeed) (TopicMeta, error) {
	d.mu.Lock()
	key := strings.ToLower(strings.TrimSpace(seed.Name))
	meta, ok := d.topics[key]
	if !ok {
		tShort := "sb-" + sanitizePubSubID(seed.Name)
		meta = TopicMeta{
			Name:        seed.Name,
			PubSubTopic: tShort,
			DefaultTTL:  DefaultMessageTTL,
			CreatedAt:   d.clock().UTC(),
		}
		d.topics[key] = meta
	}
	d.mu.Unlock()

	for _, s := range seed.Subscriptions {
		_, _ = d.EnsureSubscription(ctx, seed.Name, s)
	}
	return meta, nil
}

func (d *MemoryDriver) GetTopic(_ context.Context, name string) (TopicMeta, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	m, ok := d.topics[strings.ToLower(strings.TrimSpace(name))]
	return m, ok
}

func (d *MemoryDriver) TopicExists(ctx context.Context, name string) bool {
	_, ok := d.GetTopic(ctx, name)
	return ok
}

func (d *MemoryDriver) ListTopics(_ context.Context) []TopicMeta {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]TopicMeta, 0, len(d.topics))
	for _, t := range d.topics {
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (d *MemoryDriver) DeleteTopic(_ context.Context, name string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	key := strings.ToLower(strings.TrimSpace(name))
	t, ok := d.topics[key]
	if !ok {
		return entityNotFoundErr(name)
	}
	delete(d.topics, key)
	for _, subShort := range d.topicSubs[t.PubSubTopic] {
		delete(d.subs, subShort)
	}
	delete(d.topicSubs, t.PubSubTopic)
	return nil
}

func (d *MemoryDriver) EnsureSubscription(_ context.Context, topicName string, seed SubscriptionSeed) (SubscriptionMeta, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	tKey := strings.ToLower(strings.TrimSpace(topicName))
	tMeta, ok := d.topics[tKey]
	if !ok {
		return SubscriptionMeta{}, entityNotFoundErr(topicName)
	}
	target := ParseEntityTarget(topicName + "/Subscriptions/" + seed.Name)
	maxDeliv := seed.MaxDeliveryCount
	if maxDeliv <= 0 {
		maxDeliv = 10
	}
	var rules []RuleMeta
	if strings.TrimSpace(seed.FilterExpression) != "" {
		rules = append(rules, RuleMeta{
			Name:       "$Default",
			FilterType: RuleFilterSql,
			SqlFilter:  seed.FilterExpression,
		})
	} else {
		rules = append(rules, RuleMeta{
			Name:       "$Default",
			FilterType: RuleFilterTrue,
			SqlFilter:  "1=1",
		})
	}
	d.ensureSubLocked(tMeta.PubSubTopic, target.SubShort, target.DLQTopic, seed.RequiresSession, maxDeliv, rules)
	d.ensureSubLocked(target.DLQTopic, target.DLQSub, "", false, 1000, nil)
	return SubscriptionMeta{
		TopicName:        topicName,
		Name:             seed.Name,
		PubSubSub:        target.SubShort,
		DLQTopic:         target.DLQTopic,
		DLQSub:           target.DLQSub,
		RequiresSession:  seed.RequiresSession,
		LockDuration:     DefaultLockDuration,
		MaxDeliveryCount: maxDeliv,
		Rules:            rules,
		PubSubFilter:     CompileSQLFilterToPubSub(seed.FilterExpression),
		CreatedAt:        d.clock().UTC(),
	}, nil
}

func (d *MemoryDriver) GetSubscription(_ context.Context, topicName, subName string) (SubscriptionMeta, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	t, ok := d.topics[strings.ToLower(strings.TrimSpace(topicName))]
	if !ok {
		return SubscriptionMeta{}, false
	}
	target := ParseEntityTarget(topicName + "/Subscriptions/" + subName)
	s, ok := d.subs[target.SubShort]
	if !ok {
		return SubscriptionMeta{}, false
	}
	_ = t
	return SubscriptionMeta{
		TopicName:        topicName,
		Name:             subName,
		PubSubSub:        target.SubShort,
		DLQTopic:         target.DLQTopic,
		DLQSub:           target.DLQSub,
		RequiresSession:  s.requiresSession,
		LockDuration:     DefaultLockDuration,
		MaxDeliveryCount: s.maxDeliveryCount,
		Rules:            append([]RuleMeta(nil), s.rules...),
	}, true
}

func (d *MemoryDriver) SubscriptionExists(ctx context.Context, topicName, subName string) bool {
	_, ok := d.GetSubscription(ctx, topicName, subName)
	return ok
}

func (d *MemoryDriver) ListSubscriptions(_ context.Context, topicName string) []SubscriptionMeta {
	d.mu.Lock()
	defer d.mu.Unlock()
	t, ok := d.topics[strings.ToLower(strings.TrimSpace(topicName))]
	if !ok {
		return nil
	}
	prefix := t.PubSubTopic + "-sub-"
	var out []SubscriptionMeta
	for _, subShort := range d.topicSubs[t.PubSubTopic] {
		s := d.subs[subShort]
		if s == nil {
			continue
		}
		name := strings.TrimPrefix(subShort, prefix)
		out = append(out, SubscriptionMeta{
			TopicName:        topicName,
			Name:             name,
			PubSubSub:        subShort,
			RequiresSession:  s.requiresSession,
			LockDuration:     DefaultLockDuration,
			MaxDeliveryCount: s.maxDeliveryCount,
			Rules:            append([]RuleMeta(nil), s.rules...),
		})
	}
	return out
}

func (d *MemoryDriver) DeleteSubscription(_ context.Context, topicName, subName string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	target := ParseEntityTarget(topicName + "/Subscriptions/" + subName)
	if _, ok := d.subs[target.SubShort]; !ok {
		return entityNotFoundErr(target.Entity)
	}
	delete(d.subs, target.SubShort)
	delete(d.subs, target.DLQSub)
	return nil
}

func (d *MemoryDriver) GetRules(_ context.Context, topicName, subName string) ([]RuleMeta, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	target := ParseEntityTarget(topicName + "/Subscriptions/" + subName)
	s, ok := d.subs[target.SubShort]
	if !ok {
		return nil, entityNotFoundErr(target.Entity)
	}
	return append([]RuleMeta(nil), s.rules...), nil
}

func (d *MemoryDriver) AddRule(_ context.Context, topicName, subName string, rule RuleMeta) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	target := ParseEntityTarget(topicName + "/Subscriptions/" + subName)
	s, ok := d.subs[target.SubShort]
	if !ok {
		return entityNotFoundErr(target.Entity)
	}
	for i, r := range s.rules {
		if r.Name == rule.Name {
			s.rules[i] = rule
			return nil
		}
	}
	s.rules = append(s.rules, rule)
	return nil
}

func (d *MemoryDriver) RemoveRule(_ context.Context, topicName, subName, ruleName string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	target := ParseEntityTarget(topicName + "/Subscriptions/" + subName)
	s, ok := d.subs[target.SubShort]
	if !ok {
		return entityNotFoundErr(target.Entity)
	}
	for i, r := range s.rules {
		if r.Name == ruleName {
			s.rules = append(s.rules[:i], s.rules[i+1:]...)
			return nil
		}
	}
	return entityNotFoundErr(ruleName)
}

func storageKey(account, name string) string {
	return strings.ToLower(strings.TrimSpace(account)) + "\x00" + strings.ToLower(strings.TrimSpace(name))
}

func (d *MemoryDriver) EnsureStorageQueue(_ context.Context, account string, seed StorageQueueSeed) (StorageQueueMeta, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if account == "" {
		account = d.cfg.StorageAccountName
	}
	k := storageKey(account, seed.Name)
	if existing, ok := d.storageQueues[k]; ok {
		return existing, nil
	}
	ttl := DefaultStorageQueueTTL
	if seed.MessageTTLSeconds > 0 {
		ttl = time.Duration(seed.MessageTTLSeconds) * time.Second
	}
	vis := 30 * time.Second
	if seed.VisibilityTimeoutSeconds > 0 {
		vis = time.Duration(seed.VisibilityTimeoutSeconds) * time.Second
	}
	tShort := "azq-" + sanitizePubSubID(account) + "-" + sanitizePubSubID(seed.Name)
	sShort := tShort + "-sub"
	meta := StorageQueueMeta{
		Account:           account,
		Name:              seed.Name,
		PubSubTopic:       tShort,
		PubSubSub:         sShort,
		MessageTTL:        ttl,
		VisibilityTimeout: vis,
		Metadata:          make(map[string]string),
		CreatedAt:         d.clock().UTC(),
	}
	d.storageQueues[k] = meta
	d.ensureSubLocked(tShort, sShort, "", false, 1000, nil)
	return meta, nil
}

func (d *MemoryDriver) GetStorageQueue(_ context.Context, account, name string) (StorageQueueMeta, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if account == "" {
		account = d.cfg.StorageAccountName
	}
	m, ok := d.storageQueues[storageKey(account, name)]
	return m, ok
}

func (d *MemoryDriver) StorageQueueExists(ctx context.Context, account, name string) bool {
	_, ok := d.GetStorageQueue(ctx, account, name)
	return ok
}

func (d *MemoryDriver) SetStorageQueueMetadata(_ context.Context, account, name string, meta map[string]string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if account == "" {
		account = d.cfg.StorageAccountName
	}
	k := storageKey(account, name)
	sq, ok := d.storageQueues[k]
	if !ok {
		return storageQueueNotFoundErr(name)
	}
	sq.Metadata = make(map[string]string, len(meta))
	for mk, mv := range meta {
		sq.Metadata[mk] = mv
	}
	d.storageQueues[k] = sq
	return nil
}

func (d *MemoryDriver) ListStorageQueues(_ context.Context, account string) []StorageQueueMeta {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []StorageQueueMeta
	for _, sq := range d.storageQueues {
		if account == "" || strings.EqualFold(sq.Account, account) {
			out = append(out, sq)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (d *MemoryDriver) DeleteStorageQueue(_ context.Context, account, name string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if account == "" {
		account = d.cfg.StorageAccountName
	}
	k := storageKey(account, name)
	sq, ok := d.storageQueues[k]
	if !ok {
		return storageQueueNotFoundErr(name)
	}
	delete(d.storageQueues, k)
	delete(d.subs, sq.PubSubSub)
	delete(d.topicSubs, sq.PubSubTopic)
	return nil
}

func (d *MemoryDriver) ApproxStorageQueueCount(_ context.Context, account, name string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	if account == "" {
		account = d.cfg.StorageAccountName
	}
	sq, ok := d.storageQueues[storageKey(account, name)]
	if !ok {
		return 0
	}
	sub := d.subs[sq.PubSubSub]
	if sub == nil {
		return 0
	}
	n := 0
	for _, m := range sub.messages {
		if !m.acked {
			n++
		}
	}
	return n
}

func (d *MemoryDriver) Publish(_ context.Context, entity string, msg Message) (int64, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.publishLocked(entity, msg)
}

func (d *MemoryDriver) PublishBatch(_ context.Context, entity string, msgs []Message) ([]int64, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	seqs := make([]int64, 0, len(msgs))
	for _, msg := range msgs {
		seq, err := d.publishLocked(entity, msg)
		if err != nil {
			return nil, err
		}
		seqs = append(seqs, seq)
	}
	return seqs, nil
}

func (d *MemoryDriver) publishLocked(entity string, msg Message) (int64, error) {
	seq := msg.SequenceNumber
	if seq <= 0 {
		seq = d.nextSeq()
	}
	msg.SequenceNumber = seq
	if msg.MessageID == "" {
		msg.MessageID = uuid.NewString()
	}
	now := d.clock().UTC()
	if msg.EnqueuedTimeUtc.IsZero() {
		msg.EnqueuedTimeUtc = now
	}

	var topicShort string
	var requiresDedup bool
	var dedupWin time.Duration
	if strings.HasPrefix(entity, "azq-") {
		topicShort = entity
	} else if sq, ok := d.storageQueues[storageKey(d.cfg.StorageAccountName, entity)]; ok && !d.existsSBEntityLocked(entity) {
		topicShort = sq.PubSubTopic
	} else {
		target := ParseEntityTarget(entity)
		qKey := strings.ToLower(target.QueueOrTopic)
		if q, ok := d.queues[qKey]; ok {
			if target.IsDLQ {
				topicShort = q.DLQTopic
			} else {
				topicShort = q.PubSubTopic
			}
			requiresDedup = q.RequiresDuplicateDetection
			dedupWin = q.DuplicateDetectionWindow
		} else if t, ok := d.topics[qKey]; ok {
			topicShort = t.PubSubTopic
		} else {
			return 0, entityNotFoundErr(entity)
		}
	}

	if requiresDedup && msg.MessageID != "" {
		cache := d.dedupCache[topicShort]
		if cache == nil {
			cache = make(map[string]time.Time)
			d.dedupCache[topicShort] = cache
		}
		if exp, exists := cache[msg.MessageID]; exists && now.Before(exp) {
			return seq, nil
		}
		cache[msg.MessageID] = now.Add(dedupWin)
	}

	data, attrs, ordKey := encodeMessageToPubSub(msg, d.cfg.SchemaMode)
	subShorts := d.topicSubs[topicShort]
	for _, subShort := range subShorts {
		sub := d.subs[subShort]
		if sub == nil {
			continue
		}
		if len(sub.rules) > 0 {
			matched := false
			for _, r := range sub.rules {
				if MatchesRule(r, msg) {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}
		mm := &memMessage{
			id:          msg.MessageID,
			seq:         seq,
			data:        append([]byte(nil), data...),
			attrs:       attrs,
			orderingKey: ordKey,
			publishTime: now,
			visibleAt:   now,
		}
		sub.messages = append(sub.messages, mm)
		d.appendPeekLocked(subShort, decodePubSubToMessage(mm.data, mm.attrs, mm.id, mm.publishTime, 0, mm.seq, mm.orderingKey))
	}
	return seq, nil
}

func (d *MemoryDriver) existsSBEntityLocked(name string) bool {
	k := strings.ToLower(strings.TrimSpace(name))
	if _, ok := d.queues[k]; ok {
		return true
	}
	if _, ok := d.topics[k]; ok {
		return true
	}
	return false
}

func (d *MemoryDriver) appendPeekLocked(subShort string, msg Message) {
	buf := append(d.peekBuf[subShort], msg)
	if len(buf) > 512 {
		buf = buf[len(buf)-512:]
	}
	d.peekBuf[subShort] = buf
}

func (d *MemoryDriver) Pull(ctx context.Context, target SubTarget, maxMessages int, sessionID string, wait time.Duration) ([]PulledMessage, error) {
	if maxMessages <= 0 {
		maxMessages = 1
	}
	deadline := d.clock().Add(wait)
	for {
		msgs, exists, err := d.pullOnce(target, maxMessages, sessionID)
		if err != nil {
			return nil, err
		}
		if !exists {
			return nil, entityNotFoundErr(target.Entity)
		}
		if len(msgs) > 0 || wait <= 0 || !d.clock().Before(deadline) {
			return msgs, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func (d *MemoryDriver) pullOnce(target SubTarget, maxMessages int, sessionID string) ([]PulledMessage, bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	sub, ok := d.subs[target.SubShort]
	if !ok {
		return nil, false, nil
	}

	now := d.clock().UTC()
	var out []PulledMessage
	blockedKeys := make(map[string]bool)
	for _, mm := range sub.messages {
		if mm.acked {
			continue
		}
		if mm.inflight && now.Before(mm.visibleAt) {
			if mm.orderingKey != "" {
				blockedKeys[mm.orderingKey] = true
			}
			continue
		}
		if mm.inflight && !now.Before(mm.visibleAt) {
			mm.inflight = false
		}
		if sessionID != "" && mm.orderingKey != sessionID {
			continue
		}
		if mm.orderingKey != "" && blockedKeys[mm.orderingKey] {
			continue
		}

		mm.deliveryAttempt++
		msg := decodePubSubToMessage(mm.data, mm.attrs, mm.id, mm.publishTime, mm.deliveryAttempt, mm.seq, mm.orderingKey)

		// Auto-DLQ if MaxDeliveryCount exceeded and not already pulling from DLQ.
		if !target.IsDLQ && sub.maxDeliveryCount > 0 && mm.deliveryAttempt > sub.maxDeliveryCount && sub.dlqTopic != "" {
			mm.acked = true
			d.moveToDLQLocked(sub.dlqTopic, msg, "MaxDeliveryCountExceeded", "Message exceeded MaxDeliveryCount")
			continue
		}

		mm.inflight = true
		mm.visibleAt = now.Add(DefaultLockDuration)
		mm.ackID = uuid.NewString()
		if mm.orderingKey != "" {
			blockedKeys[mm.orderingKey] = true
		}

		out = append(out, PulledMessage{
			AckID:           mm.ackID,
			SubName:         target.SubShort,
			DeliveryAttempt: mm.deliveryAttempt,
			Message:         msg,
		})
		if len(out) >= maxMessages {
			break
		}
	}
	return out, true, nil
}

func (d *MemoryDriver) moveToDLQLocked(dlqTopic string, msg Message, reason, desc string) {
	if msg.Attributes == nil {
		msg.Attributes = make(map[string]string)
	}
	if reason != "" {
		msg.Properties.DeadLetterReason = reason
		msg.Attributes["DeadLetterReason"] = reason
	}
	if desc != "" {
		msg.Properties.DeadLetterErrorDescription = desc
		msg.Attributes["DeadLetterErrorDescription"] = desc
	}
	msg.Attributes["_sb_original_seq"] = strconv.FormatInt(msg.SequenceNumber, 10)
	data, attrs, ordKey := encodeMessageToPubSub(msg, codec.SchemaModeBilingualNative)
	now := d.clock().UTC()
	for _, dlqSubShort := range d.topicSubs[dlqTopic] {
		dlqSub := d.subs[dlqSubShort]
		if dlqSub == nil {
			continue
		}
		dlqSub.messages = append(dlqSub.messages, &memMessage{
			id:          msg.MessageID,
			seq:         d.nextSeq(),
			data:        data,
			attrs:       attrs,
			orderingKey: ordKey,
			publishTime: now,
			visibleAt:   now,
		})
	}
}

func (d *MemoryDriver) Acknowledge(_ context.Context, subShort string, ackIDs ...string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	sub, ok := d.subs[subShort]
	if !ok {
		return nil
	}
	wanted := make(map[string]struct{}, len(ackIDs))
	for _, id := range ackIDs {
		wanted[id] = struct{}{}
	}
	for _, mm := range sub.messages {
		if _, ok := wanted[mm.ackID]; ok {
			mm.acked = true
			mm.inflight = false
		}
	}
	return nil
}

func (d *MemoryDriver) ModifyAckDeadline(_ context.Context, subShort, ackID string, deadline time.Duration) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	sub, ok := d.subs[subShort]
	if !ok {
		return nil
	}
	now := d.clock().UTC()
	for _, mm := range sub.messages {
		if mm.ackID == ackID && !mm.acked {
			if deadline <= 0 {
				mm.inflight = false
				mm.visibleAt = now
			} else {
				mm.inflight = true
				mm.visibleAt = now.Add(deadline)
			}
			return nil
		}
	}
	return nil
}

func (d *MemoryDriver) DeadLetter(_ context.Context, target SubTarget, ackID string, msg Message, reason, desc string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	sub, ok := d.subs[target.SubShort]
	if !ok {
		return entityNotFoundErr(target.Entity)
	}
	for _, mm := range sub.messages {
		if mm.ackID == ackID {
			mm.acked = true
			mm.inflight = false
			break
		}
	}
	dlqTopic := target.DLQTopic
	if sub.dlqTopic != "" {
		dlqTopic = sub.dlqTopic
	}
	d.moveToDLQLocked(dlqTopic, msg, reason, desc)
	return nil
}

func (d *MemoryDriver) Seek(_ context.Context, subShort string, t time.Time) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	sub, ok := d.subs[subShort]
	if !ok {
		return nil
	}
	for _, mm := range sub.messages {
		if !mm.publishTime.After(t) {
			mm.acked = true
			mm.inflight = false
		}
	}
	return nil
}

func (d *MemoryDriver) ScheduleMessage(ctx context.Context, entity string, msg Message, enqueueAt time.Time) (int64, error) {
	now := d.clock().UTC()
	if enqueueAt.Sub(now) > MaxScheduleHorizon {
		return 0, &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			HTTPStatus: 400,
			Code:       "InvalidOperationException",
			Message:    "ScheduledEnqueueTimeUtc exceeds Cloud Tasks 30-day maximum schedule horizon.",
		}
	}

	d.mu.Lock()
	target := ParseEntityTarget(entity)
	var topicFull string
	if strings.HasPrefix(entity, "azq-") {
		topicFull = fmt.Sprintf("projects/%s/topics/%s", d.cfg.GCPProjectID, entity)
	} else if sq, ok := d.storageQueues[storageKey(d.cfg.StorageAccountName, entity)]; ok && !d.existsSBEntityLocked(entity) {
		topicFull = fmt.Sprintf("projects/%s/topics/%s", d.cfg.GCPProjectID, sq.PubSubTopic)
	} else if d.existsSBEntityLocked(target.QueueOrTopic) {
		topicFull = fmt.Sprintf("projects/%s/topics/%s", d.cfg.GCPProjectID, target.TopicShort)
	} else {
		d.mu.Unlock()
		return 0, entityNotFoundErr(entity)
	}
	seq := d.nextSeq()
	msg.SequenceNumber = seq
	d.mu.Unlock()

	var taskName string
	if d.tasks != nil {
		data, attrs, ordKey := encodeMessageToPubSub(msg, d.cfg.SchemaMode)
		var err error
		taskName, err = d.tasks.EnqueueScheduledPublish(ctx, seq, topicFull, data, attrs, ordKey, enqueueAt)
		if err != nil {
			return 0, err
		}
	}

	delay := time.Until(enqueueAt)
	if delay < 0 {
		delay = 0
	}

	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return seq, nil
	}
	item := &memScheduledItem{
		seq:      seq,
		entity:   entity,
		msg:      msg,
		taskName: taskName,
	}
	item.timer = time.AfterFunc(delay, func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		if d.closed || item.canceled {
			return
		}
		delete(d.scheduled, seq)
		_, _ = d.publishLocked(item.entity, item.msg)
	})
	d.scheduled[seq] = item
	d.mu.Unlock()
	return seq, nil
}

func (d *MemoryDriver) CancelScheduledMessage(ctx context.Context, _ string, seq int64) error {
	d.mu.Lock()
	item, ok := d.scheduled[seq]
	if !ok || item.canceled {
		d.mu.Unlock()
		return &errmap.DomainError{
			Kind:       errmap.KindNotFound,
			HTTPStatus: 404,
			Code:       "com.microsoft:MessageNotFoundError",
			Message:    fmt.Sprintf("Scheduled message %d not found.", seq),
			Cause:      ErrScheduledNotFound,
		}
	}
	item.canceled = true
	if item.timer != nil {
		item.timer.Stop()
	}
	taskName := item.taskName
	delete(d.scheduled, seq)
	d.mu.Unlock()

	if d.tasks != nil {
		_, _ = d.tasks.CancelScheduledTask(ctx, taskName, seq)
	}
	return nil
}

func (d *MemoryDriver) DeferMessage(_ context.Context, target SubTarget, ackID string, msg Message) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if sub, ok := d.subs[target.SubShort]; ok {
		for _, mm := range sub.messages {
			if mm.ackID == ackID {
				mm.acked = true
				mm.inflight = false
				break
			}
		}
	}
	entKey := strings.ToLower(target.Entity)
	m := d.deferred[entKey]
	if m == nil {
		m = make(map[int64]Message)
		d.deferred[entKey] = m
	}
	msg.Properties.State = "Deferred"
	m[msg.SequenceNumber] = msg
	return nil
}

func (d *MemoryDriver) ReceiveDeferred(_ context.Context, target SubTarget, seqs []int64) ([]Message, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	entKey := strings.ToLower(target.Entity)
	m := d.deferred[entKey]
	if len(m) == 0 {
		return nil, &errmap.DomainError{
			Kind:       errmap.KindNotFound,
			HTTPStatus: 404,
			Code:       "com.microsoft:MessageNotFoundError",
			Message:    "Deferred message not found.",
			Cause:      ErrDeferredNotFound,
		}
	}
	var out []Message
	for _, seq := range seqs {
		msg, ok := m[seq]
		if !ok {
			return nil, &errmap.DomainError{
				Kind:       errmap.KindNotFound,
				HTTPStatus: 404,
				Code:       "com.microsoft:MessageNotFoundError",
				Message:    fmt.Sprintf("Deferred message %d not found.", seq),
				Cause:      ErrDeferredNotFound,
			}
		}
		delete(m, seq)
		msg.Properties.State = "Active"
		out = append(out, msg)
	}
	return out, nil
}

func (d *MemoryDriver) PeekMessages(_ context.Context, target SubTarget, fromSeq int64, count int) ([]Message, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if count <= 0 {
		count = 1
	}
	var out []Message
	for _, m := range d.peekBuf[target.SubShort] {
		if m.SequenceNumber >= fromSeq {
			out = append(out, m)
			if len(out) >= count {
				return out, nil
			}
		}
	}
	return out, nil
}

func sessionKey(entity, sessionID string) string {
	norm := ParseEntityTarget(entity).Entity
	if norm == "" {
		norm = strings.TrimSpace(entity)
	}
	return strings.ToLower(norm) + "\x00" + sessionID
}

func (d *MemoryDriver) AcquireSessionLock(_ context.Context, entity, sessionID, owner string, ttl time.Duration) (SessionLockInfo, error) {
	if ttl <= 0 {
		ttl = DefaultLockDuration
	}
	if owner == "" {
		owner = "anonymous"
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	now := d.clock().UTC()
	k := sessionKey(entity, sessionID)
	cur := d.sessions[k]
	if cur != nil && now.Before(cur.lockedUntil) && cur.owner != owner {
		return SessionLockInfo{}, sessionCannotBeLockedErr(entity, sessionID)
	}
	if cur == nil {
		cur = &memSessionLock{state: d.sessionState[k]}
		d.sessions[k] = cur
	}
	cur.owner = owner
	cur.lockedUntil = now.Add(ttl)
	return SessionLockInfo{
		Entity:      entity,
		SessionID:   sessionID,
		Owner:       owner,
		LockedUntil: cur.lockedUntil,
	}, nil
}

func (d *MemoryDriver) RenewSessionLock(_ context.Context, entity, sessionID, owner string, ttl time.Duration) (SessionLockInfo, error) {
	if ttl <= 0 {
		ttl = DefaultLockDuration
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	now := d.clock().UTC()
	k := sessionKey(entity, sessionID)
	cur := d.sessions[k]
	if cur == nil || !now.Before(cur.lockedUntil) || (owner != "" && cur.owner != owner) {
		return SessionLockInfo{}, sessionCannotBeLockedErr(entity, sessionID)
	}
	cur.lockedUntil = now.Add(ttl)
	return SessionLockInfo{
		Entity:      entity,
		SessionID:   sessionID,
		Owner:       cur.owner,
		LockedUntil: cur.lockedUntil,
	}, nil
}

func (d *MemoryDriver) ReleaseSessionLock(_ context.Context, entity, sessionID, owner string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	k := sessionKey(entity, sessionID)
	cur := d.sessions[k]
	if cur == nil {
		return nil
	}
	if owner == "" || cur.owner == owner {
		cur.lockedUntil = time.Time{}
		cur.owner = ""
	}
	return nil
}

func (d *MemoryDriver) GetSessionState(_ context.Context, entity, sessionID string) ([]byte, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	k := sessionKey(entity, sessionID)
	return append([]byte(nil), d.sessionState[k]...), nil
}

func (d *MemoryDriver) SetSessionState(_ context.Context, entity, sessionID string, state []byte) error {
	if len(state) > DefaultMaxSessionStateSize {
		return &errmap.DomainError{
			Kind:       errmap.KindPayloadTooLarge,
			HTTPStatus: 413,
			Code:       "PayloadTooLarge",
			Message:    "Session state exceeds 256 KiB limit.",
		}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	k := sessionKey(entity, sessionID)
	cp := append([]byte(nil), state...)
	d.sessionState[k] = cp
	if cur := d.sessions[k]; cur != nil {
		cur.state = cp
	}
	return nil
}

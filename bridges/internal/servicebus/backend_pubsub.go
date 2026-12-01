package servicebus

import (
	"context"
	"fmt"
	"math"
	"net"
	"sort"
	"strconv"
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
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

// PubSubDriver implements ServiceBusBackend against Cloud Pub/Sub (or PUBSUB_EMULATOR_HOST)
// plus Firestore (sessions/deferred state) and Cloud Tasks (scheduled messages).
type PubSubDriver struct {
	cfg        Config
	topicAdmin *pubsub.TopicAdminClient
	subAdmin   *pubsub.SubscriptionAdminClient
	fsState    *FirestoreStateStore
	tasks      *CloudTasksClient
	clock      func() time.Time
	seq        atomic.Int64

	mu            sync.RWMutex
	queues        map[string]QueueMeta
	topics        map[string]TopicMeta
	subs          map[string]SubscriptionMeta
	storageQueues map[string]StorageQueueMeta
	rules         map[string][]RuleMeta
	sessions      map[string]*memSessionLock
	sessionState  map[string][]byte
	deferred      map[string]map[int64]Message
	peekBuf       map[string][]Message
	scheduled     map[int64]string // seq -> taskName

	attemptMu        sync.Mutex
	attempts         map[string]int                                             // subShort+"\x00"+psMsgID -> count
	ackMsgKey        map[string]sbAckMeta                                       // subShort+"\x00"+ackID -> meta
	sessionBuf       map[string]map[string]map[string]*pubsubpb.ReceivedMessage // subShort -> sessionID -> msgID -> rm
	sessionOrder     map[string]map[string][]string                             // subShort -> sessionID -> []msgID
	sessionSeen      map[string]map[string]struct{}                             // subShort -> msgID -> seen
	sessionPublishMu sync.Mutex
}

type sbAckMeta struct {
	attKey    string
	sbMsgID   string
	sessionID string
}

var _ ServiceBusBackend = (*PubSubDriver)(nil)

// NewPubSubDriver initializes Pub/Sub gRPC clients via gcpclient.BuildDialConfig and
// optional FirestoreStateStore + CloudTasksClient.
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
		return nil, fmt.Errorf("servicebus: build pubsub dial config: %w", err)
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
		return nil, fmt.Errorf("servicebus: NewTopicAdminClient: %w", err)
	}
	subAdmin, err := pubsub.NewSubscriptionAdminClient(ctx, clientOpts...)
	if err != nil {
		_ = topicAdmin.Close()
		return nil, fmt.Errorf("servicebus: NewSubscriptionAdminClient: %w", err)
	}

	var fsState *FirestoreStateStore
	if cfg.EnableFirestoreState && (cfg.FirestoreEmulatorHost != "" || strings.EqualFold(cfg.LeaseStoreMode, "firestore") || (cfg.GCPProjectID != "" && cfg.MockGCPEndpoint == "")) {
		fsClient, err := newFirestoreClient(ctx, cfg)
		if err != nil {
			_ = topicAdmin.Close()
			_ = subAdmin.Close()
			return nil, fmt.Errorf("servicebus: init firestore state store: %w", err)
		}
		fsState = NewFirestoreStateStore(fsClient)
	}

	var tasks *CloudTasksClient
	if cfg.EnableCloudTasks || cfg.MockGCPEndpoint != "" {
		tasks = NewCloudTasksClient(cfg.MockGCPEndpoint, cfg.GCPProjectID, cfg.GCPRegion, cfg.CloudTasksQueueName)
	}

	d := &PubSubDriver{
		cfg:           cfg,
		topicAdmin:    topicAdmin,
		subAdmin:      subAdmin,
		fsState:       fsState,
		tasks:         tasks,
		clock:         time.Now,
		queues:        make(map[string]QueueMeta),
		topics:        make(map[string]TopicMeta),
		subs:          make(map[string]SubscriptionMeta),
		storageQueues: make(map[string]StorageQueueMeta),
		rules:         make(map[string][]RuleMeta),
		sessions:      make(map[string]*memSessionLock),
		sessionState:  make(map[string][]byte),
		deferred:      make(map[string]map[int64]Message),
		peekBuf:       make(map[string][]Message),
		scheduled:     make(map[int64]string),
		attempts:      make(map[string]int),
		ackMsgKey:     make(map[string]sbAckMeta),
		sessionBuf:    make(map[string]map[string]map[string]*pubsubpb.ReceivedMessage),
		sessionOrder:  make(map[string]map[string][]string),
		sessionSeen:   make(map[string]map[string]struct{}),
	}

	seedCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for _, q := range cfg.SeedQueues {
		if _, err := d.EnsureQueue(seedCtx, q); err != nil {
			d.registerQueueLocal(q)
		}
	}
	for _, t := range cfg.SeedTopics {
		if _, err := d.EnsureTopic(seedCtx, t); err != nil {
			d.registerTopicLocal(t)
		}
	}
	for _, sq := range cfg.SeedStorageQueues {
		if _, err := d.EnsureStorageQueue(seedCtx, cfg.StorageAccountName, sq); err != nil {
			d.registerStorageQueueLocal(cfg.StorageAccountName, sq)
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
	}
	return nil
}

func (d *PubSubDriver) Close() error {
	var err1, err2, err3 error
	if d.topicAdmin != nil {
		err1 = d.topicAdmin.Close()
	}
	if d.subAdmin != nil {
		err2 = d.subAdmin.Close()
	}
	if d.fsState != nil {
		err3 = d.fsState.Close()
	}
	if err1 != nil {
		return err1
	}
	if err2 != nil {
		return err2
	}
	return err3
}

func (d *PubSubDriver) fullTopic(short string) string {
	return fmt.Sprintf("projects/%s/topics/%s", d.cfg.GCPProjectID, short)
}

func (d *PubSubDriver) fullSub(short string) string {
	return fmt.Sprintf("projects/%s/subscriptions/%s", d.cfg.GCPProjectID, short)
}

func (d *PubSubDriver) nextSeq() int64 {
	nowMicro := d.clock().UTC().UnixMicro()
	cnt := d.seq.Add(1) & 0xfff
	s := (nowMicro << 12) | cnt
	if s <= 0 {
		s = d.seq.Add(1)
	}
	return s
}

func (d *PubSubDriver) ensureTopicAndSub(ctx context.Context, topicShort, subShort string, ordered bool, ackSecs int32, dlqTopicShort string, maxDeliv int32, filter string) error {
	tFull := d.fullTopic(topicShort)
	if _, err := d.topicAdmin.CreateTopic(ctx, &pubsubpb.Topic{Name: tFull}); err != nil && status.Code(err) != codes.AlreadyExists {
		return err
	}
	if dlqTopicShort != "" {
		dlqFull := d.fullTopic(dlqTopicShort)
		if _, err := d.topicAdmin.CreateTopic(ctx, &pubsubpb.Topic{Name: dlqFull}); err != nil && status.Code(err) != codes.AlreadyExists {
			return err
		}
		dlqSubFull := d.fullSub(dlqTopicShort + "-sub")
		if _, err := d.subAdmin.CreateSubscription(ctx, &pubsubpb.Subscription{
			Name:               dlqSubFull,
			Topic:              dlqFull,
			AckDeadlineSeconds: 60,
		}); err != nil && status.Code(err) != codes.AlreadyExists {
			return err
		}
	}
	if subShort == "" {
		return nil
	}
	if ackSecs < 10 {
		ackSecs = 10
	} else if ackSecs > 600 {
		ackSecs = 600
	}
	subReq := &pubsubpb.Subscription{
		Name:                  d.fullSub(subShort),
		Topic:                 tFull,
		AckDeadlineSeconds:    ackSecs,
		EnableMessageOrdering: ordered && d.cfg.PubSubEmulatorHost == "",
		Filter:                filter,
	}
	if dlqTopicShort != "" && maxDeliv > 0 {
		psMaxDeliv := maxDeliv
		if psMaxDeliv < 5 {
			psMaxDeliv = 5
		} else if psMaxDeliv > 100 {
			psMaxDeliv = 100
		}
		subReq.DeadLetterPolicy = &pubsubpb.DeadLetterPolicy{
			DeadLetterTopic:     d.fullTopic(dlqTopicShort),
			MaxDeliveryAttempts: psMaxDeliv,
		}
	}
	if _, err := d.subAdmin.CreateSubscription(ctx, subReq); err != nil && status.Code(err) != codes.AlreadyExists {
		return err
	}
	return nil
}

func (d *PubSubDriver) buildQueueMeta(seed QueueSeed) QueueMeta {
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
	target := ParseEntityTarget(seed.Name)
	return QueueMeta{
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
		CreatedAt:                  d.clock().UTC(),
	}
}

func (d *PubSubDriver) registerQueueLocal(seed QueueSeed) QueueMeta {
	meta := d.buildQueueMeta(seed)
	d.mu.Lock()
	d.queues[strings.ToLower(seed.Name)] = meta
	d.mu.Unlock()
	return meta
}

func (d *PubSubDriver) EnsureQueue(ctx context.Context, seed QueueSeed) (QueueMeta, error) {
	meta := d.buildQueueMeta(seed)
	if err := d.ensureTopicAndSub(ctx, meta.PubSubTopic, meta.PubSubSub, meta.RequiresSession, int32(meta.LockDuration.Seconds()), meta.DLQTopic, int32(meta.MaxDeliveryCount), ""); err != nil {
		return QueueMeta{}, err
	}
	d.mu.Lock()
	d.queues[strings.ToLower(seed.Name)] = meta
	d.mu.Unlock()
	return meta, nil
}

func (d *PubSubDriver) GetQueue(_ context.Context, name string) (QueueMeta, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	m, ok := d.queues[strings.ToLower(strings.TrimSpace(name))]
	return m, ok
}

func (d *PubSubDriver) QueueExists(ctx context.Context, name string) bool {
	_, ok := d.GetQueue(ctx, name)
	return ok
}

func (d *PubSubDriver) ListQueues(_ context.Context) []QueueMeta {
	d.mu.RLock()
	defer d.mu.RUnlock()
	out := make([]QueueMeta, 0, len(d.queues))
	for _, q := range d.queues {
		out = append(out, q)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (d *PubSubDriver) DeleteQueue(ctx context.Context, name string) error {
	d.mu.Lock()
	key := strings.ToLower(strings.TrimSpace(name))
	q, ok := d.queues[key]
	if ok {
		delete(d.queues, key)
	}
	d.mu.Unlock()
	if !ok {
		return entityNotFoundErr(name)
	}
	_ = d.subAdmin.DeleteSubscription(ctx, &pubsubpb.DeleteSubscriptionRequest{Subscription: d.fullSub(q.PubSubSub)})
	_ = d.topicAdmin.DeleteTopic(ctx, &pubsubpb.DeleteTopicRequest{Topic: d.fullTopic(q.PubSubTopic)})
	return nil
}

func (d *PubSubDriver) registerSubscriptionLocal(topicName string, seed SubscriptionSeed) SubscriptionMeta {
	target := ParseEntityTarget(topicName + "/Subscriptions/" + seed.Name)
	maxDeliv := seed.MaxDeliveryCount
	if maxDeliv <= 0 {
		maxDeliv = 10
	}
	psFilter := CompileSQLFilterToPubSub(seed.FilterExpression)
	var rules []RuleMeta
	if strings.TrimSpace(seed.FilterExpression) != "" {
		rules = append(rules, RuleMeta{Name: "$Default", FilterType: RuleFilterSql, SqlFilter: seed.FilterExpression})
	} else {
		rules = append(rules, RuleMeta{Name: "$Default", FilterType: RuleFilterTrue, SqlFilter: "1=1"})
	}
	meta := SubscriptionMeta{
		TopicName:        topicName,
		Name:             seed.Name,
		PubSubSub:        target.SubShort,
		DLQTopic:         target.DLQTopic,
		DLQSub:           target.DLQSub,
		RequiresSession:  seed.RequiresSession,
		LockDuration:     DefaultLockDuration,
		MaxDeliveryCount: maxDeliv,
		Rules:            rules,
		PubSubFilter:     psFilter,
		CreatedAt:        d.clock().UTC(),
	}
	d.mu.Lock()
	d.subs[strings.ToLower(target.Entity)] = meta
	d.rules[strings.ToLower(target.Entity)] = rules
	d.mu.Unlock()
	return meta
}

func (d *PubSubDriver) registerTopicLocal(seed TopicSeed) TopicMeta {
	tShort := "sb-" + sanitizePubSubID(seed.Name)
	meta := TopicMeta{
		Name:        seed.Name,
		PubSubTopic: tShort,
		DefaultTTL:  DefaultMessageTTL,
		CreatedAt:   d.clock().UTC(),
	}
	d.mu.Lock()
	d.topics[strings.ToLower(seed.Name)] = meta
	d.mu.Unlock()
	for _, s := range seed.Subscriptions {
		d.registerSubscriptionLocal(seed.Name, s)
	}
	return meta
}

func (d *PubSubDriver) EnsureTopic(ctx context.Context, seed TopicSeed) (TopicMeta, error) {
	meta := d.registerTopicLocal(seed)
	if err := d.ensureTopicAndSub(ctx, meta.PubSubTopic, "", false, 60, "", 0, ""); err != nil {
		return TopicMeta{}, err
	}
	for _, s := range seed.Subscriptions {
		_, _ = d.EnsureSubscription(ctx, seed.Name, s)
	}
	return meta, nil
}

func (d *PubSubDriver) GetTopic(_ context.Context, name string) (TopicMeta, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	m, ok := d.topics[strings.ToLower(strings.TrimSpace(name))]
	return m, ok
}

func (d *PubSubDriver) TopicExists(ctx context.Context, name string) bool {
	_, ok := d.GetTopic(ctx, name)
	return ok
}

func (d *PubSubDriver) ListTopics(_ context.Context) []TopicMeta {
	d.mu.RLock()
	defer d.mu.RUnlock()
	out := make([]TopicMeta, 0, len(d.topics))
	for _, t := range d.topics {
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (d *PubSubDriver) DeleteTopic(ctx context.Context, name string) error {
	d.mu.Lock()
	key := strings.ToLower(strings.TrimSpace(name))
	t, ok := d.topics[key]
	if ok {
		delete(d.topics, key)
	}
	d.mu.Unlock()
	if !ok {
		return entityNotFoundErr(name)
	}
	_ = d.topicAdmin.DeleteTopic(ctx, &pubsubpb.DeleteTopicRequest{Topic: d.fullTopic(t.PubSubTopic)})
	return nil
}

func (d *PubSubDriver) EnsureSubscription(ctx context.Context, topicName string, seed SubscriptionSeed) (SubscriptionMeta, error) {
	t, ok := d.GetTopic(ctx, topicName)
	if !ok {
		return SubscriptionMeta{}, entityNotFoundErr(topicName)
	}
	target := ParseEntityTarget(topicName + "/Subscriptions/" + seed.Name)
	maxDeliv := seed.MaxDeliveryCount
	if maxDeliv <= 0 {
		maxDeliv = 10
	}
	psFilter := CompileSQLFilterToPubSub(seed.FilterExpression)
	if err := d.ensureTopicAndSub(ctx, t.PubSubTopic, target.SubShort, seed.RequiresSession, 60, target.DLQTopic, int32(maxDeliv), psFilter); err != nil {
		return SubscriptionMeta{}, err
	}
	var rules []RuleMeta
	if strings.TrimSpace(seed.FilterExpression) != "" {
		rules = append(rules, RuleMeta{Name: "$Default", FilterType: RuleFilterSql, SqlFilter: seed.FilterExpression})
	} else {
		rules = append(rules, RuleMeta{Name: "$Default", FilterType: RuleFilterTrue, SqlFilter: "1=1"})
	}
	meta := SubscriptionMeta{
		TopicName:        topicName,
		Name:             seed.Name,
		PubSubSub:        target.SubShort,
		DLQTopic:         target.DLQTopic,
		DLQSub:           target.DLQSub,
		RequiresSession:  seed.RequiresSession,
		LockDuration:     DefaultLockDuration,
		MaxDeliveryCount: maxDeliv,
		Rules:            rules,
		PubSubFilter:     psFilter,
		CreatedAt:        d.clock().UTC(),
	}
	d.mu.Lock()
	d.subs[strings.ToLower(target.Entity)] = meta
	d.rules[strings.ToLower(target.Entity)] = rules
	d.mu.Unlock()
	return meta, nil
}

func (d *PubSubDriver) GetSubscription(_ context.Context, topicName, subName string) (SubscriptionMeta, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	target := ParseEntityTarget(topicName + "/Subscriptions/" + subName)
	m, ok := d.subs[strings.ToLower(target.Entity)]
	return m, ok
}

func (d *PubSubDriver) SubscriptionExists(ctx context.Context, topicName, subName string) bool {
	_, ok := d.GetSubscription(ctx, topicName, subName)
	return ok
}

func (d *PubSubDriver) ListSubscriptions(_ context.Context, topicName string) []SubscriptionMeta {
	d.mu.RLock()
	defer d.mu.RUnlock()
	var out []SubscriptionMeta
	for _, s := range d.subs {
		if strings.EqualFold(s.TopicName, topicName) {
			out = append(out, s)
		}
	}
	return out
}

func (d *PubSubDriver) DeleteSubscription(ctx context.Context, topicName, subName string) error {
	target := ParseEntityTarget(topicName + "/Subscriptions/" + subName)
	d.mu.Lock()
	key := strings.ToLower(target.Entity)
	s, ok := d.subs[key]
	if ok {
		delete(d.subs, key)
	}
	d.mu.Unlock()
	if !ok {
		return entityNotFoundErr(target.Entity)
	}
	_ = d.subAdmin.DeleteSubscription(ctx, &pubsubpb.DeleteSubscriptionRequest{Subscription: d.fullSub(s.PubSubSub)})
	return nil
}

func (d *PubSubDriver) GetRules(_ context.Context, topicName, subName string) ([]RuleMeta, error) {
	target := ParseEntityTarget(topicName + "/Subscriptions/" + subName)
	d.mu.RLock()
	defer d.mu.RUnlock()
	key := strings.ToLower(target.Entity)
	if _, ok := d.subs[key]; !ok {
		return nil, entityNotFoundErr(target.Entity)
	}
	return append([]RuleMeta(nil), d.rules[key]...), nil
}

func (d *PubSubDriver) AddRule(ctx context.Context, topicName, subName string, rule RuleMeta) error {
	target := ParseEntityTarget(topicName + "/Subscriptions/" + subName)
	key := strings.ToLower(target.Entity)
	d.mu.Lock()
	subMeta, ok := d.subs[key]
	if !ok {
		d.mu.Unlock()
		return entityNotFoundErr(target.Entity)
	}
	rs := append([]RuleMeta(nil), d.rules[key]...)
	replaced := false
	for i, r := range rs {
		if r.Name == rule.Name {
			rs[i] = rule
			replaced = true
			break
		}
	}
	if !replaced {
		rs = append(rs, rule)
	}
	d.rules[key] = rs
	d.mu.Unlock()

	if len(rs) == 1 {
		var filter string
		if rs[0].Correlation != nil {
			filter = CompileCorrelationFilter(rs[0].Correlation)
		} else {
			filter = CompileSQLFilterToPubSub(rs[0].SqlFilter)
		}
		if filter != "" {
			_, _ = d.subAdmin.UpdateSubscription(ctx, &pubsubpb.UpdateSubscriptionRequest{
				Subscription: &pubsubpb.Subscription{
					Name:   d.fullSub(subMeta.PubSubSub),
					Filter: filter,
				},
				UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"filter"}},
			})
		}
	}
	return nil
}

func (d *PubSubDriver) RemoveRule(_ context.Context, topicName, subName, ruleName string) error {
	target := ParseEntityTarget(topicName + "/Subscriptions/" + subName)
	key := strings.ToLower(target.Entity)
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.subs[key]; !ok {
		return entityNotFoundErr(target.Entity)
	}
	rs := d.rules[key]
	for i, r := range rs {
		if r.Name == ruleName {
			d.rules[key] = append(rs[:i], rs[i+1:]...)
			return nil
		}
	}
	return entityNotFoundErr(ruleName)
}

func (d *PubSubDriver) registerStorageQueueLocal(account string, seed StorageQueueSeed) StorageQueueMeta {
	if account == "" {
		account = d.cfg.StorageAccountName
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
	d.mu.Lock()
	d.storageQueues[storageKey(account, seed.Name)] = meta
	d.mu.Unlock()
	return meta
}

func (d *PubSubDriver) EnsureStorageQueue(ctx context.Context, account string, seed StorageQueueSeed) (StorageQueueMeta, error) {
	meta := d.registerStorageQueueLocal(account, seed)
	if err := d.ensureTopicAndSub(ctx, meta.PubSubTopic, meta.PubSubSub, false, int32(meta.VisibilityTimeout.Seconds()), "", 0, ""); err != nil {
		return StorageQueueMeta{}, err
	}
	return meta, nil
}

func (d *PubSubDriver) GetStorageQueue(_ context.Context, account, name string) (StorageQueueMeta, bool) {
	if account == "" {
		account = d.cfg.StorageAccountName
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	m, ok := d.storageQueues[storageKey(account, name)]
	return m, ok
}

func (d *PubSubDriver) StorageQueueExists(ctx context.Context, account, name string) bool {
	_, ok := d.GetStorageQueue(ctx, account, name)
	return ok
}

func (d *PubSubDriver) SetStorageQueueMetadata(_ context.Context, account, name string, meta map[string]string) error {
	if account == "" {
		account = d.cfg.StorageAccountName
	}
	k := storageKey(account, name)
	d.mu.Lock()
	defer d.mu.Unlock()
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

func (d *PubSubDriver) ListStorageQueues(_ context.Context, account string) []StorageQueueMeta {
	d.mu.RLock()
	defer d.mu.RUnlock()
	var out []StorageQueueMeta
	for _, sq := range d.storageQueues {
		if account == "" || strings.EqualFold(sq.Account, account) {
			out = append(out, sq)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (d *PubSubDriver) DeleteStorageQueue(ctx context.Context, account, name string) error {
	if account == "" {
		account = d.cfg.StorageAccountName
	}
	k := storageKey(account, name)
	d.mu.Lock()
	sq, ok := d.storageQueues[k]
	if ok {
		delete(d.storageQueues, k)
	}
	d.mu.Unlock()
	if !ok {
		return storageQueueNotFoundErr(name)
	}
	_ = d.subAdmin.DeleteSubscription(ctx, &pubsubpb.DeleteSubscriptionRequest{Subscription: d.fullSub(sq.PubSubSub)})
	_ = d.topicAdmin.DeleteTopic(ctx, &pubsubpb.DeleteTopicRequest{Topic: d.fullTopic(sq.PubSubTopic)})
	return nil
}

func (d *PubSubDriver) ApproxStorageQueueCount(_ context.Context, _ string, _ string) int {
	return 0
}

func (d *PubSubDriver) ensureTargetPubSub(ctx context.Context, target SubTarget) bool {
	d.mu.RLock()
	if q, ok := d.queues[strings.ToLower(target.QueueOrTopic)]; ok {
		d.mu.RUnlock()
		return d.ensureTopicAndSub(ctx, q.PubSubTopic, q.PubSubSub, q.RequiresSession, int32(q.LockDuration.Seconds()), q.DLQTopic, int32(q.MaxDeliveryCount), "") == nil
	}
	if target.IsTopic && target.Subscription != "" {
		if sub, ok := d.subs[strings.ToLower(target.Entity)]; ok {
			d.mu.RUnlock()
			return d.ensureTopicAndSub(ctx, target.TopicShort, sub.PubSubSub, sub.RequiresSession, int32(sub.LockDuration.Seconds()), sub.DLQTopic, int32(sub.MaxDeliveryCount), sub.PubSubFilter) == nil
		}
	}
	if t, ok := d.topics[strings.ToLower(target.QueueOrTopic)]; ok {
		var subs []SubscriptionMeta
		for _, sub := range d.subs {
			if strings.EqualFold(sub.TopicName, t.Name) {
				subs = append(subs, sub)
			}
		}
		d.mu.RUnlock()
		if err := d.ensureTopicAndSub(ctx, t.PubSubTopic, "", false, 60, "", 0, ""); err != nil {
			return false
		}
		for _, sub := range subs {
			if err := d.ensureTopicAndSub(ctx, t.PubSubTopic, sub.PubSubSub, sub.RequiresSession, int32(sub.LockDuration.Seconds()), sub.DLQTopic, int32(sub.MaxDeliveryCount), sub.PubSubFilter); err != nil {
				return false
			}
		}
		return true
	}
	if sq, ok := d.storageQueues[storageKey(d.cfg.StorageAccountName, target.Entity)]; ok {
		d.mu.RUnlock()
		return d.ensureTopicAndSub(ctx, sq.PubSubTopic, sq.PubSubSub, false, int32(sq.VisibilityTimeout.Seconds()), "", 0, "") == nil
	}
	for _, sq := range d.storageQueues {
		if sq.PubSubTopic == target.Entity || (target.TopicShort != "" && sq.PubSubTopic == target.TopicShort) || (target.SubShort != "" && sq.PubSubSub == target.SubShort) {
			d.mu.RUnlock()
			return d.ensureTopicAndSub(ctx, sq.PubSubTopic, sq.PubSubSub, false, int32(sq.VisibilityTimeout.Seconds()), "", 0, "") == nil
		}
	}
	d.mu.RUnlock()
	return false
}

func (d *PubSubDriver) resolveTopicShort(entity string) (string, bool) {
	if strings.HasPrefix(entity, "azq-") {
		return entity, true
	}
	target := ParseEntityTarget(entity)
	d.mu.RLock()
	defer d.mu.RUnlock()
	if q, ok := d.queues[strings.ToLower(target.QueueOrTopic)]; ok {
		if target.IsDLQ {
			return q.DLQTopic, true
		}
		return q.PubSubTopic, true
	}
	if t, ok := d.topics[strings.ToLower(target.QueueOrTopic)]; ok {
		return t.PubSubTopic, true
	}
	if sq, ok := d.storageQueues[storageKey(d.cfg.StorageAccountName, entity)]; ok {
		return sq.PubSubTopic, true
	}
	return "", false
}

func (d *PubSubDriver) Publish(ctx context.Context, entity string, msg Message) (int64, error) {
	seqs, err := d.PublishBatch(ctx, entity, []Message{msg})
	if err != nil {
		return 0, err
	}
	return seqs[0], nil
}

func (d *PubSubDriver) PublishBatch(ctx context.Context, entity string, msgs []Message) ([]int64, error) {
	topicShort, ok := d.resolveTopicShort(entity)
	if !ok {
		return nil, entityNotFoundErr(entity)
	}
	target := ParseEntityTarget(entity)
	pbMsgs := make([]*pubsubpb.PubsubMessage, 0, len(msgs))
	seqs := make([]int64, 0, len(msgs))
	type sessOrderEntry struct {
		sid   string
		msgID string
	}
	var sessEntries []sessOrderEntry
	for _, msg := range msgs {
		seq := msg.SequenceNumber
		if seq <= 0 {
			seq = d.nextSeq()
		}
		msg.SequenceNumber = seq
		if msg.MessageID == "" {
			msg.MessageID = uuid.NewString()
		}
		data, attrs, ordKey := encodeMessageToPubSub(msg, d.cfg.SchemaMode)
		pbMsgs = append(pbMsgs, &pubsubpb.PubsubMessage{
			Data:        data,
			Attributes:  attrs,
			OrderingKey: ordKey,
		})
		seqs = append(seqs, seq)
		sid := msg.Properties.SessionId
		if sid == "" {
			sid = ordKey
		}
		if sid != "" {
			sessEntries = append(sessEntries, sessOrderEntry{sid: sid, msgID: msg.MessageID})
		}

		d.mu.Lock()
		buf := append(d.peekBuf[target.SubShort], msg)
		if len(buf) > 512 {
			buf = buf[len(buf)-512:]
		}
		d.peekBuf[target.SubShort] = buf
		d.mu.Unlock()
	}

	if len(sessEntries) > 0 {
		d.sessionPublishMu.Lock()
		d.attemptMu.Lock()
		if d.sessionOrder == nil {
			d.sessionOrder = make(map[string]map[string][]string)
		}
		if d.sessionSeen == nil {
			d.sessionSeen = make(map[string]map[string]struct{})
		}
		if d.sessionOrder[target.SubShort] == nil {
			d.sessionOrder[target.SubShort] = make(map[string][]string)
		}
		if d.sessionSeen[target.SubShort] == nil {
			d.sessionSeen[target.SubShort] = make(map[string]struct{})
		}
		for _, se := range sessEntries {
			d.sessionOrder[target.SubShort][se.sid] = append(d.sessionOrder[target.SubShort][se.sid], se.msgID)
			d.sessionSeen[target.SubShort][se.msgID] = struct{}{}
		}
		d.attemptMu.Unlock()

		_, err := d.topicAdmin.Publish(ctx, &pubsubpb.PublishRequest{
			Topic:    d.fullTopic(topicShort),
			Messages: pbMsgs,
		})
		if status.Code(err) == codes.NotFound && d.ensureTargetPubSub(ctx, target) {
			_, err = d.topicAdmin.Publish(ctx, &pubsubpb.PublishRequest{
				Topic:    d.fullTopic(topicShort),
				Messages: pbMsgs,
			})
		}
		if err != nil {
			d.attemptMu.Lock()
			for _, se := range sessEntries {
				d.removeSessionOrderLocked(target.SubShort, se.sid, se.msgID)
			}
			d.attemptMu.Unlock()
			d.sessionPublishMu.Unlock()
			return nil, err
		}
		d.sessionPublishMu.Unlock()
		return seqs, nil
	}

	_, err := d.topicAdmin.Publish(ctx, &pubsubpb.PublishRequest{
		Topic:    d.fullTopic(topicShort),
		Messages: pbMsgs,
	})
	if status.Code(err) == codes.NotFound && d.ensureTargetPubSub(ctx, target) {
		_, err = d.topicAdmin.Publish(ctx, &pubsubpb.PublishRequest{
			Topic:    d.fullTopic(topicShort),
			Messages: pbMsgs,
		})
	}
	if err != nil {
		return nil, err
	}
	return seqs, nil
}

func (d *PubSubDriver) removeSessionOrderLocked(subShort, sessionID, msgID string) {
	if bySess := d.sessionOrder[subShort]; bySess != nil {
		q := bySess[sessionID]
		for i, id := range q {
			if id == msgID {
				q = append(q[:i], q[i+1:]...)
				break
			}
		}
		if len(q) == 0 {
			delete(bySess, sessionID)
		} else {
			bySess[sessionID] = q
		}
	}
	if bySess := d.sessionBuf[subShort]; bySess != nil {
		if byID := bySess[sessionID]; byID != nil {
			delete(byID, msgID)
		}
	}
}

func (d *PubSubDriver) popSessionBuffered(subShort, sessionID string, maxMessages int) []*pubsubpb.ReceivedMessage {
	if sessionID == "" || maxMessages <= 0 {
		return nil
	}
	d.attemptMu.Lock()
	defer d.attemptMu.Unlock()
	bySess := d.sessionBuf[subShort]
	if bySess == nil {
		return nil
	}
	byID := bySess[sessionID]
	if len(byID) == 0 {
		return nil
	}
	if ord := d.sessionOrder[subShort][sessionID]; len(ord) > 0 {
		headID := ord[0]
		if rm, ok := byID[headID]; ok && rm != nil {
			delete(byID, headID)
			return []*pubsubpb.ReceivedMessage{rm}
		}
		return nil
	}
	var out []*pubsubpb.ReceivedMessage
	for id, rm := range byID {
		out = append(out, rm)
		delete(byID, id)
		if len(out) >= maxMessages {
			break
		}
	}
	return out
}

func (d *PubSubDriver) pushSessionBuffered(subShort, sessionID, msgID string, rm *pubsubpb.ReceivedMessage) {
	if rm == nil || msgID == "" {
		return
	}
	d.attemptMu.Lock()
	defer d.attemptMu.Unlock()
	if d.sessionBuf == nil {
		d.sessionBuf = make(map[string]map[string]map[string]*pubsubpb.ReceivedMessage)
	}
	if d.sessionBuf[subShort] == nil {
		d.sessionBuf[subShort] = make(map[string]map[string]*pubsubpb.ReceivedMessage)
	}
	if d.sessionBuf[subShort][sessionID] == nil {
		d.sessionBuf[subShort][sessionID] = make(map[string]*pubsubpb.ReceivedMessage)
	}
	d.sessionBuf[subShort][sessionID][msgID] = rm
}

func (d *PubSubDriver) checkSessionOrderLocked(subShort, sessionID, msgID string) (deliver bool, alreadyAcked bool, shouldBuffer bool) {
	ord := d.sessionOrder[subShort][sessionID]
	inOrder := false
	for _, id := range ord {
		if id == msgID {
			inOrder = true
			break
		}
	}
	if !inOrder {
		if _, seen := d.sessionSeen[subShort][msgID]; seen {
			return false, true, false
		}
	}
	if len(ord) == 0 {
		return true, false, false
	}
	if msgID == ord[0] {
		return true, false, false
	}
	if inOrder {
		return false, false, true
	}
	return false, false, false
}

func (d *PubSubDriver) toPulledMessage(subShort string, rm *pubsubpb.ReceivedMessage) PulledMessage {
	m := rm.GetMessage()
	pubTime := d.clock().UTC()
	if m.GetPublishTime() != nil {
		pubTime = m.GetPublishTime().AsTime()
	}
	msg := decodePubSubToMessage(m.GetData(), m.GetAttributes(), m.GetMessageId(), pubTime, 1, 0, m.GetOrderingKey())
	msgSID := msg.Properties.SessionId
	if msgSID == "" {
		msgSID = m.GetOrderingKey()
	}
	localAttempt := d.recordDeliveryAttempt(subShort, m.GetMessageId(), msg.MessageID, msgSID, rm.GetAckId())
	attempt := int(rm.GetDeliveryAttempt())
	if attempt < localAttempt {
		attempt = localAttempt
	}
	if attempt <= 0 {
		attempt = 1
	}
	msg.DeliveryCount = attempt
	msg.Properties.DeliveryCount = attempt
	return PulledMessage{
		AckID:           rm.GetAckId(),
		SubName:         subShort,
		DeliveryAttempt: attempt,
		Message:         msg,
	}
}

func (d *PubSubDriver) Pull(ctx context.Context, target SubTarget, maxMessages int, sessionID string, wait time.Duration) ([]PulledMessage, error) {
	if maxMessages <= 0 {
		maxMessages = 1
	}
	if buffered := d.popSessionBuffered(target.SubShort, sessionID, maxMessages); len(buffered) > 0 {
		out := make([]PulledMessage, 0, len(buffered))
		for _, rm := range buffered {
			out = append(out, d.toPulledMessage(target.SubShort, rm))
		}
		return out, nil
	}

	deadline := d.clock().Add(wait)
	pullBatch := maxMessages
	if sessionID != "" && pullBatch < 10 {
		pullBatch = 10
	}
	zeroWaitBufferedTries := 0
	ensured := false
	for {
		if buffered := d.popSessionBuffered(target.SubShort, sessionID, maxMessages); len(buffered) > 0 {
			out := make([]PulledMessage, 0, len(buffered))
			for _, rm := range buffered {
				out = append(out, d.toPulledMessage(target.SubShort, rm))
			}
			return out, nil
		}

		pullTimeout := time.Second
		if wait > 0 {
			rem := deadline.Sub(d.clock())
			if rem <= 0 {
				return nil, nil
			}
			pullTimeout = rem
			if pullTimeout > 10*time.Second {
				pullTimeout = 10 * time.Second
			}
		}
		pullCtx, cancel := context.WithTimeout(ctx, pullTimeout)
		resp, err := d.subAdmin.Pull(pullCtx, &pubsubpb.PullRequest{
			Subscription:      d.fullSub(target.SubShort),
			ReturnImmediately: wait <= 0,
			MaxMessages:       int32(pullBatch),
		})
		cancel()
		if err != nil {
			if status.Code(err) == codes.DeadlineExceeded || (pullCtx.Err() == context.DeadlineExceeded && ctx.Err() == nil) {
				if wait <= 0 || !d.clock().Before(deadline) {
					return nil, nil
				}
				continue
			}
			if status.Code(err) == codes.NotFound {
				if !ensured && d.ensureTargetPubSub(ctx, target) {
					ensured = true
					continue
				}
				return nil, entityNotFoundErr(target.Entity)
			}
			return nil, err
		}
		var out []PulledMessage
		bufferedOther := false
		for _, rm := range resp.GetReceivedMessages() {
			if rm.GetMessage() == nil {
				continue
			}
			m := rm.GetMessage()
			pubTime := d.clock().UTC()
			if m.GetPublishTime() != nil {
				pubTime = m.GetPublishTime().AsTime()
			}
			msg := decodePubSubToMessage(m.GetData(), m.GetAttributes(), m.GetMessageId(), pubTime, 1, 0, m.GetOrderingKey())
			msgSID := msg.Properties.SessionId
			if msgSID == "" {
				msgSID = m.GetOrderingKey()
			}
			if sessionID != "" && msgSID != sessionID {
				d.attemptMu.Lock()
				_, alreadyAcked, _ := d.checkSessionOrderLocked(target.SubShort, msgSID, msg.MessageID)
				d.attemptMu.Unlock()
				if alreadyAcked {
					_ = d.subAdmin.Acknowledge(ctx, &pubsubpb.AcknowledgeRequest{
						Subscription: d.fullSub(target.SubShort),
						AckIds:       []string{rm.GetAckId()},
					})
					continue
				}
				bufferedOther = true
				d.pushSessionBuffered(target.SubShort, msgSID, msg.MessageID, rm)
				_ = d.ModifyAckDeadline(ctx, target.SubShort, rm.GetAckId(), 30*time.Second)
				continue
			}
			if sessionID != "" {
				d.attemptMu.Lock()
				deliver, alreadyAcked, shouldBuffer := d.checkSessionOrderLocked(target.SubShort, sessionID, msg.MessageID)
				d.attemptMu.Unlock()
				if alreadyAcked {
					_ = d.subAdmin.Acknowledge(ctx, &pubsubpb.AcknowledgeRequest{
						Subscription: d.fullSub(target.SubShort),
						AckIds:       []string{rm.GetAckId()},
					})
					continue
				}
				if shouldBuffer {
					bufferedOther = true
					d.pushSessionBuffered(target.SubShort, msgSID, msg.MessageID, rm)
					_ = d.ModifyAckDeadline(ctx, target.SubShort, rm.GetAckId(), 30*time.Second)
					continue
				}
				if !deliver {
					_ = d.ModifyAckDeadline(ctx, target.SubShort, rm.GetAckId(), 0)
					continue
				}
			}
			if len(out) >= maxMessages {
				if sessionID != "" {
					bufferedOther = true
					d.pushSessionBuffered(target.SubShort, msgSID, msg.MessageID, rm)
					_ = d.ModifyAckDeadline(ctx, target.SubShort, rm.GetAckId(), 30*time.Second)
				} else {
					_ = d.ModifyAckDeadline(ctx, target.SubShort, rm.GetAckId(), 0)
				}
				continue
			}
			out = append(out, d.toPulledMessage(target.SubShort, rm))
		}
		if len(out) > 0 {
			return out, nil
		}
		if buffered := d.popSessionBuffered(target.SubShort, sessionID, maxMessages); len(buffered) > 0 {
			for _, rm := range buffered {
				out = append(out, d.toPulledMessage(target.SubShort, rm))
			}
			return out, nil
		}
		if wait <= 0 {
			if bufferedOther && zeroWaitBufferedTries < 2 {
				zeroWaitBufferedTries++
				continue
			}
			return nil, nil
		}
		if !d.clock().Before(deadline) {
			return nil, nil
		}
		sleepDur := 50 * time.Millisecond
		if bufferedOther {
			sleepDur = 5 * time.Millisecond
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(sleepDur):
		}
	}
}

func (d *PubSubDriver) recordDeliveryAttempt(subShort, psMsgID, sbMsgID, sessionID, ackID string) int {
	d.attemptMu.Lock()
	defer d.attemptMu.Unlock()
	if d.attempts == nil {
		d.attempts = make(map[string]int)
	}
	if d.ackMsgKey == nil {
		d.ackMsgKey = make(map[string]sbAckMeta)
	}
	attKey := subShort + "\x00" + psMsgID
	d.attempts[attKey]++
	attempt := d.attempts[attKey]
	if ackID != "" {
		d.ackMsgKey[subShort+"\x00"+ackID] = sbAckMeta{
			attKey:    attKey,
			sbMsgID:   sbMsgID,
			sessionID: sessionID,
		}
	}
	return attempt
}

func (d *PubSubDriver) clearDeliveryAttempts(subShort string, ackIDs ...string) {
	d.attemptMu.Lock()
	defer d.attemptMu.Unlock()
	for _, ackID := range ackIDs {
		ak := subShort + "\x00" + ackID
		if meta, ok := d.ackMsgKey[ak]; ok {
			delete(d.attempts, meta.attKey)
			if meta.sessionID != "" && meta.sbMsgID != "" {
				d.removeSessionOrderLocked(subShort, meta.sessionID, meta.sbMsgID)
			}
			delete(d.ackMsgKey, ak)
		}
	}
}

func (d *PubSubDriver) Acknowledge(ctx context.Context, subShort string, ackIDs ...string) error {
	if len(ackIDs) == 0 {
		return nil
	}
	err := d.subAdmin.Acknowledge(ctx, &pubsubpb.AcknowledgeRequest{
		Subscription: d.fullSub(subShort),
		AckIds:       ackIDs,
	})
	if err == nil || status.Code(err) == codes.InvalidArgument || status.Code(err) == codes.NotFound {
		d.clearDeliveryAttempts(subShort, ackIDs...)
	}
	return err
}

func (d *PubSubDriver) ModifyAckDeadline(ctx context.Context, subShort, ackID string, deadline time.Duration) error {
	var secs int32
	if deadline > 0 {
		secs = int32(math.Ceil(deadline.Seconds()))
		if secs < 1 {
			secs = 1
		} else if secs > 600 {
			secs = 600
		}
	}
	return d.subAdmin.ModifyAckDeadline(ctx, &pubsubpb.ModifyAckDeadlineRequest{
		Subscription:       d.fullSub(subShort),
		AckIds:             []string{ackID},
		AckDeadlineSeconds: secs,
	})
}

func (d *PubSubDriver) DeadLetter(ctx context.Context, target SubTarget, ackID string, msg Message, reason, desc string) error {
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
	if _, err := d.topicAdmin.Publish(ctx, &pubsubpb.PublishRequest{
		Topic: d.fullTopic(target.DLQTopic),
		Messages: []*pubsubpb.PubsubMessage{{
			Data:        data,
			Attributes:  attrs,
			OrderingKey: ordKey,
		}},
	}); err != nil {
		return err
	}
	if ackID != "" {
		return d.Acknowledge(ctx, target.SubShort, ackID)
	}
	return nil
}

func (d *PubSubDriver) Seek(ctx context.Context, subShort string, t time.Time) error {
	d.attemptMu.Lock()
	prefix := subShort + "\x00"
	for k := range d.attempts {
		if strings.HasPrefix(k, prefix) {
			delete(d.attempts, k)
		}
	}
	for k := range d.ackMsgKey {
		if strings.HasPrefix(k, prefix) {
			delete(d.ackMsgKey, k)
		}
	}
	delete(d.sessionBuf, subShort)
	delete(d.sessionOrder, subShort)
	delete(d.sessionSeen, subShort)
	d.attemptMu.Unlock()
	_, err := d.subAdmin.Seek(ctx, &pubsubpb.SeekRequest{
		Subscription: d.fullSub(subShort),
		Target:       &pubsubpb.SeekRequest_Time{Time: timestamppb.New(t)},
	})
	return err
}

func (d *PubSubDriver) UpdateStorageQueueMessage(ctx context.Context, account, queueName, subShort, ackID, newText string, hasBody, textChanged bool, deadline time.Duration) error {
	if hasBody && textChanged {
		sq, ok := d.GetStorageQueue(ctx, account, queueName)
		if !ok {
			return storageQueueNotFoundErr(queueName)
		}
		now := d.clock().UTC()
		m := Message{
			MessageID: uuid.NewString(),
			Body:      []byte(newText),
			Attributes: map[string]string{
				"_qs_account": account,
				"_qs_queue":   queueName,
			},
			EnqueuedTimeUtc: now,
		}
		if deadline > 0 {
			if _, err := d.ScheduleMessage(ctx, sq.PubSubTopic, m, now.Add(deadline)); err != nil {
				return err
			}
		} else {
			if _, err := d.Publish(ctx, sq.PubSubTopic, m); err != nil {
				return err
			}
		}
		return d.Acknowledge(ctx, subShort, ackID)
	}
	return d.ModifyAckDeadline(ctx, subShort, ackID, deadline)
}

func (d *PubSubDriver) ScheduleMessage(ctx context.Context, entity string, msg Message, enqueueAt time.Time) (int64, error) {
	if enqueueAt.Sub(d.clock().UTC()) > MaxScheduleHorizon {
		return 0, &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			HTTPStatus: 400,
			Code:       "InvalidOperationException",
			Message:    "ScheduledEnqueueTimeUtc exceeds Cloud Tasks 30-day maximum schedule horizon.",
		}
	}
	topicShort, ok := d.resolveTopicShort(entity)
	if !ok {
		return 0, entityNotFoundErr(entity)
	}
	seq := d.nextSeq()
	msg.SequenceNumber = seq
	data, attrs, ordKey := encodeMessageToPubSub(msg, d.cfg.SchemaMode)
	if d.tasks != nil {
		name, err := d.tasks.EnqueueScheduledPublish(ctx, seq, d.fullTopic(topicShort), data, attrs, ordKey, enqueueAt)
		if err != nil {
			return 0, err
		}
		d.mu.Lock()
		d.scheduled[seq] = name
		d.mu.Unlock()
	}
	return seq, nil
}

func (d *PubSubDriver) CancelScheduledMessage(ctx context.Context, _ string, seq int64) error {
	d.mu.Lock()
	taskName, ok := d.scheduled[seq]
	delete(d.scheduled, seq)
	d.mu.Unlock()
	if !ok && d.tasks == nil {
		return &errmap.DomainError{
			Kind:       errmap.KindNotFound,
			HTTPStatus: 404,
			Code:       "com.microsoft:MessageNotFoundError",
			Message:    fmt.Sprintf("Scheduled message %d not found.", seq),
			Cause:      ErrScheduledNotFound,
		}
	}
	if d.tasks != nil {
		found, err := d.tasks.CancelScheduledTask(ctx, taskName, seq)
		if err != nil {
			return err
		}
		if !found && !ok {
			return &errmap.DomainError{
				Kind:       errmap.KindNotFound,
				HTTPStatus: 404,
				Code:       "com.microsoft:MessageNotFoundError",
				Message:    fmt.Sprintf("Scheduled message %d not found.", seq),
				Cause:      ErrScheduledNotFound,
			}
		}
	}
	return nil
}

func (d *PubSubDriver) DeferMessage(ctx context.Context, target SubTarget, ackID string, msg Message) error {
	if d.fsState != nil {
		if err := d.fsState.SaveDeferred(ctx, target.Entity, msg); err != nil {
			return err
		}
	} else {
		d.mu.Lock()
		entKey := strings.ToLower(target.Entity)
		m := d.deferred[entKey]
		if m == nil {
			m = make(map[int64]Message)
			d.deferred[entKey] = m
		}
		m[msg.SequenceNumber] = msg
		d.mu.Unlock()
	}
	if ackID != "" {
		return d.Acknowledge(ctx, target.SubShort, ackID)
	}
	return nil
}

func (d *PubSubDriver) ReceiveDeferred(ctx context.Context, target SubTarget, seqs []int64) ([]Message, error) {
	if d.fsState != nil {
		var out []Message
		for _, seq := range seqs {
			m, err := d.fsState.PopDeferred(ctx, target.Entity, seq)
			if err != nil {
				return nil, err
			}
			if m == nil {
				return nil, &errmap.DomainError{
					Kind:       errmap.KindNotFound,
					HTTPStatus: 404,
					Code:       "com.microsoft:MessageNotFoundError",
					Message:    fmt.Sprintf("Deferred message %d not found.", seq),
					Cause:      ErrDeferredNotFound,
				}
			}
			out = append(out, *m)
		}
		return out, nil
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	entKey := strings.ToLower(target.Entity)
	m := d.deferred[entKey]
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
		out = append(out, msg)
	}
	return out, nil
}

func (d *PubSubDriver) PeekMessages(_ context.Context, target SubTarget, fromSeq int64, count int) ([]Message, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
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

func (d *PubSubDriver) AcquireSessionLock(_ context.Context, entity, sessionID, owner string, ttl time.Duration) (SessionLockInfo, error) {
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

func (d *PubSubDriver) RenewSessionLock(_ context.Context, entity, sessionID, owner string, ttl time.Duration) (SessionLockInfo, error) {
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

func (d *PubSubDriver) ReleaseSessionLock(_ context.Context, entity, sessionID, owner string) error {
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

func (d *PubSubDriver) GetSessionState(ctx context.Context, entity, sessionID string) ([]byte, error) {
	if d.fsState != nil {
		return d.fsState.GetSessionState(ctx, entity, sessionID)
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	return append([]byte(nil), d.sessionState[sessionKey(entity, sessionID)]...), nil
}

func (d *PubSubDriver) SetSessionState(ctx context.Context, entity, sessionID string, state []byte) error {
	if len(state) > DefaultMaxSessionStateSize {
		return &errmap.DomainError{
			Kind:       errmap.KindPayloadTooLarge,
			HTTPStatus: 413,
			Code:       "PayloadTooLarge",
			Message:    "Session state exceeds 256 KiB limit.",
		}
	}
	if d.fsState != nil {
		return d.fsState.SetSessionState(ctx, entity, sessionID, state)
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

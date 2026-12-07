package eventgrid

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/lease"
)

type topicRecord struct {
	Name              string
	Kind              string // "custom" | "namespace"
	MessageBus        string
	PubSubTopic       string
	FanoutSBQueue     string
	FanoutPubSubTopic string
	FanoutFilter      *SubscriptionFilter
	DomainName        string
	DomainTopic       string
	Subscriptions     map[string]*subscriptionRecord

	provMu            sync.Mutex
	topicProvisioned  atomic.Bool
	fanoutProvisioned atomic.Bool
}

type domainRecord struct {
	Name          string
	MessageBus    string
	PubSubTopic   string
	Subscriptions map[string]SubscriptionSeed
	DomainTopics  map[string]*topicRecord // tenant-alpha -> virtual topicRecord

	provMu          sync.Mutex
	baseProvisioned atomic.Bool
}

type subscriptionRecord struct {
	Name                string
	TopicShort          string
	SubShort            string
	DLQTopicShort       string
	LockDurationSeconds int
	MaxDeliveryCount    int
	Filter              *SubscriptionFilter
	DomainTopicFilter   string

	provMu      sync.Mutex
	provisioned atomic.Bool
}

type activeLock struct {
	LockToken     string
	TopicName     string
	SubName       string
	SubShort      string
	DLQTopicShort string
	AckID         string
	Event         CloudEvent
	Attributes    map[string]string
	ExpiresAt     time.Time
}

// ForwardAuthHeaders captures optional inbound auth/trace headers for local HTTP fan-out.
type ForwardAuthHeaders struct {
	Authorization string
	ActorToken    string
	Traceparent   string
}

// Backend coordinates Event Grid topics, Event Domains, Namespace Pull Delivery,
// Eventarc HTTP publishing, Pub/Sub drivers, and Service Bus cross-bridge fan-out.
type Backend struct {
	cfg        Config
	driver     PullDriver
	leases     *lease.Manager
	httpClient *http.Client
	sbClient   *http.Client

	bgCtx    context.Context
	bgCancel context.CancelFunc
	bgWg     sync.WaitGroup

	mu             sync.RWMutex
	provisionMu    sync.Mutex
	topics         map[string]*topicRecord
	domains        map[string]*domainRecord
	locks          map[string]*activeLock
	lastLockSweep  time.Time
	deliveryCounts map[string]int
}

const defaultBackgroundSeedTimeout = 30 * time.Second

// NewBackend creates a Backend backed by driver (MemoryDriver if nil) and registers
// configured topology in-memory without blocking on remote Pub/Sub admin RPCs.
// When driver is non-memory and seed topology is configured, best-effort background
// provisioning runs asynchronously and any unprovisioned resource is also ensured
// lazily on first use.
func NewBackend(ctx context.Context, cfg Config, driver PullDriver) (*Backend, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if driver == nil {
		driver = NewMemoryDriver()
	}
	leases, err := lease.NewManager(lease.Config{
		BridgeName: cfg.BridgeName,
		Metrics:    cfg.Metrics,
		ModifyAckDeadline: func(lCtx context.Context, info lease.LeaseInfo, extend time.Duration) error {
			return driver.ModifyAckDeadline(lCtx, info.Subscription, info.AckID, int32(extend.Seconds()))
		},
	})
	if err != nil {
		return nil, fmt.Errorf("eventgrid: init lease manager: %w", err)
	}

	bgCtx, bgCancel := context.WithCancel(ctx)
	b := &Backend{
		cfg:      cfg,
		driver:   driver,
		leases:   leases,
		bgCtx:    bgCtx,
		bgCancel: bgCancel,
		httpClient: &http.Client{
			Timeout: 3 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        32,
				MaxIdleConnsPerHost: 16,
				IdleConnTimeout:     60 * time.Second,
			},
		},
		sbClient: &http.Client{
			Timeout: 750 * time.Millisecond,
			Transport: &http.Transport{
				MaxIdleConns:        16,
				MaxIdleConnsPerHost: 8,
				IdleConnTimeout:     30 * time.Second,
			},
		},
		topics:         make(map[string]*topicRecord),
		domains:        make(map[string]*domainRecord),
		locks:          make(map[string]*activeLock),
		deliveryCounts: make(map[string]int),
	}

	for _, t := range cfg.SeedTopics {
		b.registerTopicSeedInMemory(t)
	}
	for _, d := range cfg.SeedDomains {
		b.registerDomainSeedInMemory(d)
	}

	if driver.BackendName() == "memory" {
		if err := b.provisionSeededTopology(ctx); err != nil {
			bgCancel()
			_ = leases.Shutdown(context.Background())
			return nil, err
		}
	} else if cfg.SeedE2ETopology || len(b.topics) > 0 || len(b.domains) > 0 {
		b.bgWg.Add(1)
		go b.runBackgroundSeed()
	}
	return b, nil
}

// Close releases backend and lease manager resources after stopping background seeding.
func (b *Backend) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if b.bgCancel != nil {
		b.bgCancel()
	}
	b.bgWg.Wait()

	var err1, err2 error
	if b.leases != nil {
		err1 = b.leases.Shutdown(ctx)
	}
	if b.driver != nil {
		err2 = b.driver.Close()
	}
	return errors.Join(err1, err2)
}

func (b *Backend) logger() *slog.Logger {
	if b.cfg.Logger != nil {
		return b.cfg.Logger
	}
	return slog.Default()
}

// Driver returns the active PullDriver.
func (b *Backend) Driver() PullDriver { return b.driver }

func newSubscriptionRecord(topicPubSub string, s SubscriptionSeed, domainTopic string) *subscriptionRecord {
	var subShort string
	if domainTopic != "" {
		subShort = fmt.Sprintf("%s--%s--%s", topicPubSub, sanitizeID(domainTopic), sanitizeID(s.Name))
	} else {
		subShort = fmt.Sprintf("%s--%s", topicPubSub, sanitizeID(s.Name))
	}
	dlqShort := firstNonEmpty(s.DLQTopic, subShort+"-dlq")
	lockSecs := s.LockDurationSeconds
	if lockSecs <= 0 {
		lockSecs = DefaultLockDurationSecs
	}
	maxDeliv := s.MaxDeliveryCount
	if maxDeliv <= 0 {
		maxDeliv = 10
	}
	return &subscriptionRecord{
		Name:                s.Name,
		TopicShort:          topicPubSub,
		SubShort:            subShort,
		DLQTopicShort:       dlqShort,
		LockDurationSeconds: lockSecs,
		MaxDeliveryCount:    maxDeliv,
		Filter:              s.Filter,
		DomainTopicFilter:   domainTopic,
	}
}

func (b *Backend) registerTopicSeedInMemory(seed TopicSeed) *topicRecord {
	name := strings.TrimSpace(seed.Name)
	if name == "" {
		return nil
	}
	key := strings.ToLower(name)
	mb := firstNonEmpty(seed.MessageBus, "eg-"+sanitizeID(name))
	psTopic := firstNonEmpty(seed.PubSubTopic, "eg-"+sanitizeID(name))
	kind := firstNonEmpty(seed.Kind, "custom")

	rec := &topicRecord{
		Name:              name,
		Kind:              kind,
		MessageBus:        mb,
		PubSubTopic:       psTopic,
		FanoutSBQueue:     seed.FanoutSBQueue,
		FanoutPubSubTopic: seed.FanoutPubSubTopic,
		FanoutFilter:      seed.FanoutFilter,
		Subscriptions:     make(map[string]*subscriptionRecord, len(seed.Subscriptions)),
	}
	for _, s := range seed.Subscriptions {
		subRec := newSubscriptionRecord(psTopic, s, "")
		rec.Subscriptions[strings.ToLower(s.Name)] = subRec
	}

	b.mu.Lock()
	b.topics[key] = rec
	b.mu.Unlock()
	return rec
}

func (b *Backend) registerDomainSeedInMemory(seed DomainSeed) *domainRecord {
	name := strings.TrimSpace(seed.Name)
	if name == "" {
		return nil
	}
	key := strings.ToLower(name)
	mb := firstNonEmpty(seed.MessageBus, "eg-"+sanitizeID(name))
	psTopic := firstNonEmpty(seed.PubSubTopic, "eg-"+sanitizeID(name))

	dom := &domainRecord{
		Name:          name,
		MessageBus:    mb,
		PubSubTopic:   psTopic,
		Subscriptions: make(map[string]SubscriptionSeed, len(seed.Subscriptions)),
		DomainTopics:  make(map[string]*topicRecord, len(seed.DomainTopics)),
	}
	for _, s := range seed.Subscriptions {
		dom.Subscriptions[strings.ToLower(s.Name)] = s
	}
	for _, domainTopic := range seed.DomainTopics {
		dt := strings.TrimSpace(domainTopic)
		dtKey := strings.ToLower(dt)
		if dtKey == "" {
			continue
		}
		tr := &topicRecord{
			Name:          dt,
			Kind:          "domain-topic",
			MessageBus:    mb,
			PubSubTopic:   psTopic,
			DomainName:    name,
			DomainTopic:   dt,
			Subscriptions: make(map[string]*subscriptionRecord, len(dom.Subscriptions)),
		}
		for subKey, subSeed := range dom.Subscriptions {
			tr.Subscriptions[subKey] = newSubscriptionRecord(psTopic, subSeed, dt)
		}
		dom.DomainTopics[dtKey] = tr
	}

	b.mu.Lock()
	b.domains[key] = dom
	b.mu.Unlock()
	return dom
}

func (b *Backend) runBackgroundSeed() {
	defer b.bgWg.Done()
	seedCtx, cancel := context.WithTimeout(b.bgCtx, defaultBackgroundSeedTimeout)
	defer cancel()

	if err := b.provisionSeededTopology(seedCtx); err != nil && b.bgCtx.Err() == nil {
		b.logger().Warn(
			"eventgrid: background pubsub topology seeding incomplete; will retry lazily on demand",
			"bridge", b.cfg.BridgeName,
			"error", err,
		)
	}
}

func (b *Backend) provisionSeededTopology(ctx context.Context) error {
	b.mu.RLock()
	topicKeys := make([]string, 0, len(b.topics))
	for k := range b.topics {
		topicKeys = append(topicKeys, k)
	}
	sort.Strings(topicKeys)
	topics := make([]*topicRecord, 0, len(topicKeys))
	for _, k := range topicKeys {
		topics = append(topics, b.topics[k])
	}

	domKeys := make([]string, 0, len(b.domains))
	for k := range b.domains {
		domKeys = append(domKeys, k)
	}
	sort.Strings(domKeys)
	type domSnapshot struct {
		dom *domainRecord
		dts []*topicRecord
	}
	domains := make([]domSnapshot, 0, len(domKeys))
	for _, k := range domKeys {
		d := b.domains[k]
		dtKeys := make([]string, 0, len(d.DomainTopics))
		for dtk := range d.DomainTopics {
			dtKeys = append(dtKeys, dtk)
		}
		sort.Strings(dtKeys)
		dts := make([]*topicRecord, 0, len(dtKeys))
		for _, dtk := range dtKeys {
			dts = append(dts, d.DomainTopics[dtk])
		}
		domains = append(domains, domSnapshot{dom: d, dts: dts})
	}
	b.mu.RUnlock()

	var errs []error
	for _, t := range topics {
		if ctx.Err() != nil {
			errs = append(errs, ctx.Err())
			return errors.Join(errs...)
		}
		if err := b.ensureTopicProvisioned(ctx, t); err != nil {
			errs = append(errs, err)
		}
	}
	for _, ds := range domains {
		if ctx.Err() != nil {
			errs = append(errs, ctx.Err())
			return errors.Join(errs...)
		}
		if err := b.ensureDomainBaseProvisioned(ctx, ds.dom); err != nil {
			errs = append(errs, err)
		}
		for _, tr := range ds.dts {
			if ctx.Err() != nil {
				errs = append(errs, ctx.Err())
				return errors.Join(errs...)
			}
			if err := b.ensureTopicProvisioned(ctx, tr); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

func (b *Backend) snapshotTopicSubs(t *topicRecord) []*subscriptionRecord {
	b.mu.RLock()
	keys := make([]string, 0, len(t.Subscriptions))
	for k := range t.Subscriptions {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	subs := make([]*subscriptionRecord, 0, len(keys))
	for _, k := range keys {
		subs = append(subs, t.Subscriptions[k])
	}
	b.mu.RUnlock()
	return subs
}

func (b *Backend) ensureTopicProvisioned(ctx context.Context, t *topicRecord) error {
	if t == nil {
		return nil
	}
	if t.Kind == "namespace" && !t.topicProvisioned.Load() {
		t.provMu.Lock()
		if !t.topicProvisioned.Load() {
			if err := b.driver.EnsureTopic(ctx, t.PubSubTopic); err != nil {
				t.provMu.Unlock()
				return err
			}
			t.topicProvisioned.Store(true)
		}
		t.provMu.Unlock()
	}
	if t.FanoutPubSubTopic != "" && b.cfg.PubSubEmulatorHost != "" && !t.fanoutProvisioned.Load() {
		t.provMu.Lock()
		if !t.fanoutProvisioned.Load() {
			if err := b.driver.EnsureTopic(ctx, t.FanoutPubSubTopic); err != nil {
				t.provMu.Unlock()
				return err
			}
			t.fanoutProvisioned.Store(true)
		}
		t.provMu.Unlock()
	}
	for _, sub := range b.snapshotTopicSubs(t) {
		if err := b.ensureSubRecordProvisioned(ctx, t.PubSubTopic, sub); err != nil {
			return err
		}
	}
	return nil
}

func (b *Backend) ensureDomainBaseProvisioned(ctx context.Context, dom *domainRecord) error {
	if dom == nil || dom.baseProvisioned.Load() {
		return nil
	}
	dom.provMu.Lock()
	defer dom.provMu.Unlock()
	if dom.baseProvisioned.Load() {
		return nil
	}
	if err := b.driver.EnsureTopic(ctx, dom.PubSubTopic); err != nil {
		return err
	}
	dom.baseProvisioned.Store(true)
	return nil
}

func (b *Backend) ensureSubRecordProvisioned(ctx context.Context, topicShort string, sub *subscriptionRecord) error {
	if sub == nil || sub.provisioned.Load() {
		return nil
	}
	sub.provMu.Lock()
	defer sub.provMu.Unlock()
	if sub.provisioned.Load() {
		return nil
	}
	if topicShort == "" {
		topicShort = sub.TopicShort
	}
	psFilter := CompileToPubSubFilter(sub.Filter)
	if sub.DomainTopicFilter != "" {
		dtFilter := fmt.Sprintf(`attributes.egdomaintopic = %q`, sub.DomainTopicFilter)
		if psFilter != "" {
			psFilter = dtFilter + " AND " + psFilter
		} else {
			psFilter = dtFilter
		}
	}
	if err := b.driver.EnsureSubscription(ctx, topicShort, sub.SubShort, int32(sub.LockDurationSeconds), sub.DLQTopicShort, int32(sub.MaxDeliveryCount), psFilter, sub.Filter, sub.DomainTopicFilter); err != nil {
		return err
	}
	sub.provisioned.Store(true)
	return nil
}

func (b *Backend) seedTopic(ctx context.Context, seed TopicSeed) error {
	name := strings.TrimSpace(seed.Name)
	if name == "" {
		return nil
	}
	key := strings.ToLower(name)
	mb := firstNonEmpty(seed.MessageBus, "eg-"+sanitizeID(name))
	psTopic := firstNonEmpty(seed.PubSubTopic, "eg-"+sanitizeID(name))
	kind := firstNonEmpty(seed.Kind, "custom")

	if kind == "namespace" {
		if err := b.driver.EnsureTopic(ctx, psTopic); err != nil {
			return err
		}
	}
	if seed.FanoutPubSubTopic != "" && b.cfg.PubSubEmulatorHost != "" {
		if err := b.driver.EnsureTopic(ctx, seed.FanoutPubSubTopic); err != nil {
			return err
		}
	}

	rec := &topicRecord{
		Name:              name,
		Kind:              kind,
		MessageBus:        mb,
		PubSubTopic:       psTopic,
		FanoutSBQueue:     seed.FanoutSBQueue,
		FanoutPubSubTopic: seed.FanoutPubSubTopic,
		FanoutFilter:      seed.FanoutFilter,
		Subscriptions:     make(map[string]*subscriptionRecord),
	}
	if kind == "namespace" {
		rec.topicProvisioned.Store(true)
	}
	if seed.FanoutPubSubTopic != "" && b.cfg.PubSubEmulatorHost != "" {
		rec.fanoutProvisioned.Store(true)
	}

	for _, s := range seed.Subscriptions {
		subRec, err := b.provisionSubOnTopic(ctx, rec, s, "")
		if err != nil {
			return err
		}
		rec.Subscriptions[strings.ToLower(s.Name)] = subRec
	}

	b.mu.Lock()
	b.topics[key] = rec
	b.mu.Unlock()
	return nil
}

// ensureDomainTopics provisions missing domain-topic subscriptions serialized by provisionMu.
// Lock-ordering invariant: NEVER acquire provisionMu while holding b.mu.
func (b *Backend) ensureDomainTopics(ctx context.Context, dom *domainRecord, domainTopics []string) error {
	b.provisionMu.Lock()
	defer b.provisionMu.Unlock()

	for _, domainTopic := range domainTopics {
		dt := strings.TrimSpace(domainTopic)
		dtKey := strings.ToLower(dt)
		if dtKey == "" {
			continue
		}
		b.mu.RLock()
		_, exists := dom.DomainTopics[dtKey]
		subSeeds := make([]SubscriptionSeed, 0, len(dom.Subscriptions))
		for _, subSeed := range dom.Subscriptions {
			subSeeds = append(subSeeds, subSeed)
		}
		b.mu.RUnlock()
		if exists {
			continue
		}

		tr := &topicRecord{
			Name:          dt,
			Kind:          "domain-topic",
			MessageBus:    dom.MessageBus,
			PubSubTopic:   dom.PubSubTopic,
			DomainName:    dom.Name,
			DomainTopic:   dt,
			Subscriptions: make(map[string]*subscriptionRecord),
		}
		for _, subSeed := range subSeeds {
			subRec := newSubscriptionRecord(dom.PubSubTopic, subSeed, dt)
			if err := b.ensureSubRecordProvisioned(ctx, dom.PubSubTopic, subRec); err != nil {
				return err
			}
			tr.Subscriptions[strings.ToLower(subSeed.Name)] = subRec
		}
		tr.topicProvisioned.Store(true)

		b.mu.Lock()
		if _, raceExists := dom.DomainTopics[dtKey]; !raceExists {
			dom.DomainTopics[dtKey] = tr
		}
		b.mu.Unlock()
	}
	return nil
}

func (b *Backend) provisionSubOnTopic(ctx context.Context, topic *topicRecord, s SubscriptionSeed, domainTopic string) (*subscriptionRecord, error) {
	subRec := newSubscriptionRecord(topic.PubSubTopic, s, domainTopic)
	if err := b.ensureSubRecordProvisioned(ctx, topic.PubSubTopic, subRec); err != nil {
		return nil, err
	}
	return subRec, nil
}

// TopicExists returns true if a custom/namespace topic or domain topic exists.
func (b *Backend) TopicExists(name string) bool {
	key := strings.ToLower(strings.TrimSpace(name))
	b.mu.RLock()
	defer b.mu.RUnlock()
	if _, ok := b.topics[key]; ok {
		return true
	}
	for _, d := range b.domains {
		if _, ok := d.DomainTopics[key]; ok {
			return true
		}
	}
	return false
}

// DomainExists returns true if an Event Domain exists.
func (b *Backend) DomainExists(name string) bool {
	key := strings.ToLower(strings.TrimSpace(name))
	b.mu.RLock()
	defer b.mu.RUnlock()
	_, ok := b.domains[key]
	return ok
}

// SubscriptionExists returns true if topic+sub exists.
func (b *Backend) SubscriptionExists(topicName, subName string) bool {
	_, ok := b.lookupSubscription(topicName, subName)
	return ok
}

func (b *Backend) lookupTopic(name string) (*topicRecord, bool) {
	key := strings.ToLower(strings.TrimSpace(name))
	b.mu.RLock()
	defer b.mu.RUnlock()
	if t, ok := b.topics[key]; ok {
		return t, true
	}
	for _, d := range b.domains {
		if t, ok := d.DomainTopics[key]; ok {
			return t, true
		}
	}
	return nil, false
}

func (b *Backend) lookupSubscription(topicName, subName string) (*subscriptionRecord, bool) {
	tKey := strings.ToLower(strings.TrimSpace(topicName))
	sKey := strings.ToLower(strings.TrimSpace(subName))
	b.mu.RLock()
	defer b.mu.RUnlock()
	if t, ok := b.topics[tKey]; ok {
		s, ok2 := t.Subscriptions[sKey]
		return s, ok2
	}
	for _, d := range b.domains {
		if dt, ok := d.DomainTopics[tKey]; ok {
			s, ok2 := dt.Subscriptions[sKey]
			return s, ok2
		}
	}
	return nil, false
}

// PublishTopicEvents publishes CloudEvents to a custom topic or namespace topic.
func (b *Backend) PublishTopicEvents(ctx context.Context, topicName string, events []CloudEvent, fwd ForwardAuthHeaders) error {
	if b.cfg.FaultChecker != nil && b.cfg.FaultChecker.Enabled() {
		if err := b.cfg.FaultChecker.Check(ctx, "eventarc", "eventarcpublishing", "pubsub"); err != nil {
			return mapBackendError(err)
		}
	}

	t, ok := b.lookupTopic(topicName)
	if !ok {
		return &errmap.DomainError{
			Kind:       errmap.KindNotFound,
			HTTPStatus: http.StatusNotFound,
			Code:       "ResourceNotFound",
			Message:    fmt.Sprintf("Topic %q does not exist.", topicName),
		}
	}

	events = b.enrichActorAndTrace(ctx, events, fwd.Traceparent)

	if b.cfg.MockGCPEndpoint != "" {
		if err := b.publishToMockGCPEventarc(ctx, t.MessageBus, events); err != nil {
			return err
		}
	}

	// Publish to local/PubSub pull subscriptions if namespace or has subscriptions.
	b.mu.RLock()
	hasSubs := len(t.Subscriptions) > 0
	b.mu.RUnlock()
	if t.Kind == "namespace" || hasSubs || (t.FanoutPubSubTopic != "" && b.cfg.PubSubEmulatorHost != "") {
		if err := b.ensureTopicProvisioned(ctx, t); err != nil {
			return mapBackendError(err)
		}
	}
	if t.Kind == "namespace" || hasSubs {
		for _, ce := range events {
			attrs := auditAttrsFromContext(ctx, ce)
			if err := b.driver.Publish(ctx, t.PubSubTopic, ce, attrs); err != nil {
				return mapBackendError(err)
			}
		}
	}

	// Cross-bridge fan-out (orders-topic -> sb-e2e-orders / Service Bus e2e-orders).
	if t.FanoutPubSubTopic != "" || t.FanoutSBQueue != "" {
		b.fanoutToServiceBus(ctx, t, events, fwd)
	}

	b.recordPublishedMetric(t.Name, len(events))
	return nil
}

// PublishDomainEvents publishes CloudEvents to an Event Domain, routing per egdomaintopic.
func (b *Backend) PublishDomainEvents(ctx context.Context, domainName string, events []CloudEvent, fwd ForwardAuthHeaders) error {
	if b.cfg.FaultChecker != nil && b.cfg.FaultChecker.Enabled() {
		if err := b.cfg.FaultChecker.Check(ctx, "eventarc", "eventarcpublishing", "pubsub"); err != nil {
			return mapBackendError(err)
		}
	}

	key := strings.ToLower(strings.TrimSpace(domainName))
	b.mu.RLock()
	dom, ok := b.domains[key]
	if !ok {
		b.mu.RUnlock()
		return &errmap.DomainError{
			Kind:       errmap.KindNotFound,
			HTTPStatus: http.StatusNotFound,
			Code:       "ResourceNotFound",
			Message:    fmt.Sprintf("Event domain %q does not exist.", domainName),
		}
	}
	var missing []string
	var existingDTs []*topicRecord
	seenMissing := make(map[string]struct{})
	seenExisting := make(map[string]struct{})
	for _, ce := range events {
		dt := strings.TrimSpace(ce.ExtensionString("egdomaintopic"))
		if dt == "" {
			continue
		}
		dtKey := strings.ToLower(dt)
		if tr, exists := dom.DomainTopics[dtKey]; exists {
			if _, already := seenExisting[dtKey]; !already {
				seenExisting[dtKey] = struct{}{}
				existingDTs = append(existingDTs, tr)
			}
			continue
		}
		if _, already := seenMissing[dtKey]; already {
			continue
		}
		seenMissing[dtKey] = struct{}{}
		missing = append(missing, dt)
	}
	b.mu.RUnlock()

	if err := b.ensureDomainBaseProvisioned(ctx, dom); err != nil {
		return mapBackendError(err)
	}
	for _, tr := range existingDTs {
		if err := b.ensureTopicProvisioned(ctx, tr); err != nil {
			return mapBackendError(err)
		}
	}
	if len(missing) > 0 {
		if err := b.ensureDomainTopics(ctx, dom, missing); err != nil {
			return mapBackendError(err)
		}
	}

	events = b.enrichActorAndTrace(ctx, events, fwd.Traceparent)

	if b.cfg.MockGCPEndpoint != "" {
		if err := b.publishToMockGCPEventarc(ctx, dom.MessageBus, events); err != nil {
			return err
		}
	}

	for _, ce := range events {
		attrs := auditAttrsFromContext(ctx, ce)
		if err := b.driver.Publish(ctx, dom.PubSubTopic, ce, attrs); err != nil {
			return mapBackendError(err)
		}
	}

	b.recordPublishedMetric(dom.Name, len(events))
	return nil
}

// Receive pulls up to maxEvents from topicName/subName with EgV1. lock tokens.
func (b *Backend) Receive(ctx context.Context, topicName, subName string, maxEvents int, maxWait time.Duration) (ReceiveResponse, error) {
	if b.cfg.FaultChecker != nil && b.cfg.FaultChecker.Enabled() {
		if err := b.cfg.FaultChecker.Check(ctx, "pubsub", "eventarc"); err != nil {
			return ReceiveResponse{}, mapBackendError(err)
		}
	}
	sub, ok := b.lookupSubscription(topicName, subName)
	if !ok {
		return ReceiveResponse{}, &errmap.DomainError{
			Kind:       errmap.KindNotFound,
			HTTPStatus: http.StatusNotFound,
			Code:       "ResourceNotFound",
			Message:    fmt.Sprintf("Event subscription %q on topic %q does not exist.", subName, topicName),
		}
	}

	if err := b.ensureSubRecordProvisioned(ctx, sub.TopicShort, sub); err != nil {
		return ReceiveResponse{}, mapBackendError(err)
	}

	pulled, err := b.driver.Pull(ctx, sub.SubShort, maxEvents, maxWait)
	if err != nil {
		return ReceiveResponse{}, mapBackendError(err)
	}

	now := time.Now().UTC()
	lockDur := time.Duration(sub.LockDurationSeconds) * time.Second
	if lockDur <= 0 {
		lockDur = DefaultLockDurationSecs * time.Second
	}

	details := make([]ReceiveDetail, 0, len(pulled))
	b.mu.Lock()
	if now.Sub(b.lastLockSweep) >= 10*time.Second || len(b.locks) >= 1024 {
		b.sweepExpiredLocksLocked(now)
	}
	for _, p := range pulled {
		dcKey := sub.SubShort + "\x00" + p.Event.ID
		seen := b.deliveryCounts[dcKey] + 1
		b.deliveryCounts[dcKey] = seen
		deliv := p.DeliveryAttempt
		if seen > deliv {
			deliv = seen
		}
		if deliv < 1 {
			deliv = 1
		}

		tok := encodeEgV1Token(sub.SubShort, p.AckID)
		b.locks[tok] = &activeLock{
			LockToken:     tok,
			TopicName:     topicName,
			SubName:       subName,
			SubShort:      sub.SubShort,
			DLQTopicShort: sub.DLQTopicShort,
			AckID:         p.AckID,
			Event:         p.Event,
			Attributes:    p.Attributes,
			ExpiresAt:     now.Add(lockDur),
		}
		details = append(details, ReceiveDetail{
			BrokerProperties: BrokerProperties{
				LockToken:     tok,
				DeliveryCount: deliv,
			},
			Event: p.Event,
		})
	}
	b.mu.Unlock()

	if details == nil {
		details = []ReceiveDetail{}
	}
	return ReceiveResponse{Value: details}, nil
}

// Acknowledge settles lockTokens via Pub/Sub Acknowledge and returns succeeded/failed tokens.
func (b *Backend) Acknowledge(ctx context.Context, topicName, subName string, lockTokens []string) (SettlementResponse, error) {
	if _, ok := b.lookupSubscription(topicName, subName); !ok {
		return SettlementResponse{}, &errmap.DomainError{
			Kind:       errmap.KindNotFound,
			HTTPStatus: http.StatusNotFound,
			Code:       "ResourceNotFound",
			Message:    fmt.Sprintf("Event subscription %q on topic %q does not exist.", subName, topicName),
		}
	}
	if len(lockTokens) > MaxLockTokensPerOp {
		return SettlementResponse{}, badRequestErr("At most 100 lockTokens may be settled per request.")
	}

	res := SettlementResponse{
		SucceededLockTokens: []string{},
		FailedLockTokens:    []FailedLockToken{},
	}
	for _, tok := range lockTokens {
		lk, ok := b.popLock(tok, topicName, subName)
		if !ok {
			res.FailedLockTokens = append(res.FailedLockTokens, tokenLostEntry(tok))
			continue
		}
		if err := b.driver.Acknowledge(ctx, lk.SubShort, lk.AckID); err != nil {
			res.FailedLockTokens = append(res.FailedLockTokens, failedEntryFromErr(tok, err))
			continue
		}
		b.clearDeliveryCount(lk.SubShort, lk.Event.ID)
		res.SucceededLockTokens = append(res.SucceededLockTokens, tok)
	}
	return res, nil
}

// Release releases lockTokens with delaySeconds (0, 10, 60, 600, or 3600).
func (b *Backend) Release(ctx context.Context, topicName, subName string, lockTokens []string, delaySeconds int) (SettlementResponse, error) {
	if _, ok := b.lookupSubscription(topicName, subName); !ok {
		return SettlementResponse{}, &errmap.DomainError{
			Kind:       errmap.KindNotFound,
			HTTPStatus: http.StatusNotFound,
			Code:       "ResourceNotFound",
			Message:    fmt.Sprintf("Event subscription %q on topic %q does not exist.", subName, topicName),
		}
	}
	if len(lockTokens) > MaxLockTokensPerOp {
		return SettlementResponse{}, badRequestErr("At most 100 lockTokens may be settled per request.")
	}

	res := SettlementResponse{
		SucceededLockTokens: []string{},
		FailedLockTokens:    []FailedLockToken{},
	}
	for _, tok := range lockTokens {
		lk, ok := b.popLock(tok, topicName, subName)
		if !ok {
			res.FailedLockTokens = append(res.FailedLockTokens, tokenLostEntry(tok))
			continue
		}
		if delaySeconds == 3600 && b.driver.BackendName() == "pubsub" && b.leases != nil {
			_, err := b.leases.Acquire(ctx, lease.AcquireRequest{
				Subscription:  lk.SubShort,
				AckID:         lk.AckID,
				Duration:      3600 * time.Second,
				InitialExtend: true,
			})
			if err != nil {
				res.FailedLockTokens = append(res.FailedLockTokens, failedEntryFromErr(tok, err))
				continue
			}
			res.SucceededLockTokens = append(res.SucceededLockTokens, tok)
			continue
		}
		var delay32 int32
		if delaySeconds >= 0 && delaySeconds <= math.MaxInt32 {
			delay32 = int32(delaySeconds)
		} else if delaySeconds > math.MaxInt32 {
			delay32 = math.MaxInt32
		}
		if err := b.driver.ModifyAckDeadline(ctx, lk.SubShort, lk.AckID, delay32); err != nil {
			res.FailedLockTokens = append(res.FailedLockTokens, failedEntryFromErr(tok, err))
			continue
		}
		res.SucceededLockTokens = append(res.SucceededLockTokens, tok)
	}
	return res, nil
}

// Reject dead-letters lockTokens onto the subscription DLQ topic with _eg_rejected="true" and acknowledges primary.
func (b *Backend) Reject(ctx context.Context, topicName, subName string, lockTokens []string) (SettlementResponse, error) {
	if _, ok := b.lookupSubscription(topicName, subName); !ok {
		return SettlementResponse{}, &errmap.DomainError{
			Kind:       errmap.KindNotFound,
			HTTPStatus: http.StatusNotFound,
			Code:       "ResourceNotFound",
			Message:    fmt.Sprintf("Event subscription %q on topic %q does not exist.", subName, topicName),
		}
	}
	if len(lockTokens) > MaxLockTokensPerOp {
		return SettlementResponse{}, badRequestErr("At most 100 lockTokens may be settled per request.")
	}

	res := SettlementResponse{
		SucceededLockTokens: []string{},
		FailedLockTokens:    []FailedLockToken{},
	}
	for _, tok := range lockTokens {
		lk, ok := b.popLock(tok, topicName, subName)
		if !ok {
			res.FailedLockTokens = append(res.FailedLockTokens, tokenLostEntry(tok))
			continue
		}
		dlqAttrs := make(map[string]string, len(lk.Attributes)+1)
		for k, v := range lk.Attributes {
			dlqAttrs[k] = v
		}
		dlqAttrs["_eg_rejected"] = "true"
		if lk.DLQTopicShort != "" {
			if err := b.driver.PublishToDLQ(ctx, lk.DLQTopicShort, lk.Event, dlqAttrs); err != nil {
				res.FailedLockTokens = append(res.FailedLockTokens, failedEntryFromErr(tok, err))
				continue
			}
		}
		if err := b.driver.Acknowledge(ctx, lk.SubShort, lk.AckID); err != nil {
			res.FailedLockTokens = append(res.FailedLockTokens, failedEntryFromErr(tok, err))
			continue
		}
		b.clearDeliveryCount(lk.SubShort, lk.Event.ID)
		res.SucceededLockTokens = append(res.SucceededLockTokens, tok)
	}
	return res, nil
}

// RenewLock extends the lock deadline for active lockTokens.
func (b *Backend) RenewLock(ctx context.Context, topicName, subName string, lockTokens []string) (SettlementResponse, error) {
	sub, ok := b.lookupSubscription(topicName, subName)
	if !ok {
		return SettlementResponse{}, &errmap.DomainError{
			Kind:       errmap.KindNotFound,
			HTTPStatus: http.StatusNotFound,
			Code:       "ResourceNotFound",
			Message:    fmt.Sprintf("Event subscription %q on topic %q does not exist.", subName, topicName),
		}
	}
	if len(lockTokens) > MaxLockTokensPerOp {
		return SettlementResponse{}, badRequestErr("At most 100 lockTokens may be settled per request.")
	}
	extendSecs := sub.LockDurationSeconds
	if extendSecs <= 0 {
		extendSecs = DefaultLockDurationSecs
	}
	if extendSecs > 600 {
		extendSecs = 600
	}

	res := SettlementResponse{
		SucceededLockTokens: []string{},
		FailedLockTokens:    []FailedLockToken{},
	}
	for _, tok := range lockTokens {
		lk, ok := b.getActiveLock(tok, topicName, subName)
		if !ok {
			res.FailedLockTokens = append(res.FailedLockTokens, tokenLostEntry(tok))
			continue
		}
		if err := b.driver.ModifyAckDeadline(ctx, lk.SubShort, lk.AckID, int32(extendSecs)); err != nil {
			res.FailedLockTokens = append(res.FailedLockTokens, failedEntryFromErr(tok, err))
			continue
		}
		b.mu.Lock()
		if cur, exists := b.locks[tok]; exists {
			cur.ExpiresAt = time.Now().UTC().Add(time.Duration(extendSecs) * time.Second)
		}
		b.mu.Unlock()
		res.SucceededLockTokens = append(res.SucceededLockTokens, tok)
	}
	return res, nil
}

// ARM Control Plane helpers (guarded by CPGuard AUTO_PROVISION_DEV=false/true)

func (b *Backend) ListTopics() []string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]string, 0, len(b.topics))
	for _, t := range b.topics {
		out = append(out, t.Name)
	}
	sort.Strings(out)
	return out
}

func (b *Backend) EnsureTopicProvisioned(ctx context.Context, topicName string) error {
	t, ok := b.lookupTopic(topicName)
	if !ok {
		return &errmap.DomainError{
			Kind:       errmap.KindNotFound,
			HTTPStatus: http.StatusNotFound,
			Code:       "ResourceNotFound",
			Message:    fmt.Sprintf("Topic %q does not exist.", topicName),
		}
	}
	if err := b.ensureTopicProvisioned(ctx, t); err != nil {
		return mapBackendError(err)
	}
	return nil
}

func (b *Backend) EnsureSubscriptionProvisioned(ctx context.Context, topicName, subName string) error {
	sub, ok := b.lookupSubscription(topicName, subName)
	if !ok {
		return &errmap.DomainError{
			Kind:       errmap.KindNotFound,
			HTTPStatus: http.StatusNotFound,
			Code:       "ResourceNotFound",
			Message:    fmt.Sprintf("Event subscription %q on topic %q does not exist.", subName, topicName),
		}
	}
	if err := b.ensureSubRecordProvisioned(ctx, sub.TopicShort, sub); err != nil {
		return mapBackendError(err)
	}
	return nil
}

func (b *Backend) EnsureTopicDev(ctx context.Context, name, kind string) error {
	key := strings.ToLower(strings.TrimSpace(name))
	if existing, ok := b.lookupTopic(key); ok {
		if err := b.ensureTopicProvisioned(ctx, existing); err != nil {
			return mapBackendError(err)
		}
		return nil
	}
	if err := b.seedTopic(ctx, TopicSeed{
		Name:        name,
		Kind:        firstNonEmpty(kind, "namespace"),
		MessageBus:  "eg-" + sanitizeID(name),
		PubSubTopic: "eg-" + sanitizeID(name),
	}); err != nil {
		return mapBackendError(err)
	}
	return nil
}

func (b *Backend) EnsureSubscriptionDev(ctx context.Context, topicName, subName string, filter *SubscriptionFilter) error {
	key := strings.ToLower(strings.TrimSpace(topicName))
	subKey := strings.ToLower(strings.TrimSpace(subName))
	b.mu.RLock()
	t, ok := b.topics[key]
	var existing *subscriptionRecord
	if ok {
		existing = t.Subscriptions[subKey]
	}
	b.mu.RUnlock()
	if !ok {
		return &errmap.DomainError{
			Kind:       errmap.KindNotFound,
			HTTPStatus: http.StatusNotFound,
			Code:       "ResourceNotFound",
			Message:    fmt.Sprintf("Topic %q does not exist.", topicName),
		}
	}
	if existing != nil && filter == nil {
		if err := b.ensureSubRecordProvisioned(ctx, t.PubSubTopic, existing); err != nil {
			return mapBackendError(err)
		}
		return nil
	}
	subRec, err := b.provisionSubOnTopic(ctx, t, SubscriptionSeed{
		Name:                subName,
		LockDurationSeconds: DefaultLockDurationSecs,
		MaxDeliveryCount:    10,
		Filter:              filter,
	}, "")
	if err != nil {
		return mapBackendError(err)
	}
	b.mu.Lock()
	t.Subscriptions[subKey] = subRec
	b.mu.Unlock()
	return nil
}

func (b *Backend) DeleteTopicDev(name string) error {
	key := strings.ToLower(strings.TrimSpace(name))
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.topics[key]; !ok {
		return &errmap.DomainError{
			Kind:       errmap.KindNotFound,
			HTTPStatus: http.StatusNotFound,
			Code:       "ResourceNotFound",
			Message:    fmt.Sprintf("Topic %q does not exist.", name),
		}
	}
	delete(b.topics, key)
	return nil
}

func (b *Backend) sweepExpiredLocksLocked(now time.Time) {
	for k, lk := range b.locks {
		if now.After(lk.ExpiresAt) {
			delete(b.locks, k)
		}
	}
	b.lastLockSweep = now
}

func (b *Backend) popLock(tok, topicName, subName string) (*activeLock, bool) {
	now := time.Now().UTC()
	b.mu.Lock()
	defer b.mu.Unlock()
	if now.Sub(b.lastLockSweep) >= 10*time.Second || len(b.locks) >= 1024 {
		b.sweepExpiredLocksLocked(now)
	}
	lk, ok := b.locks[tok]
	if !ok {
		return nil, false
	}
	if !strings.EqualFold(lk.TopicName, topicName) || !strings.EqualFold(lk.SubName, subName) {
		return nil, false
	}
	delete(b.locks, tok)
	if now.After(lk.ExpiresAt) {
		b.sweepExpiredLocksLocked(now)
		return nil, false
	}
	return lk, true
}

func (b *Backend) getActiveLock(tok, topicName, subName string) (*activeLock, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	lk, ok := b.locks[tok]
	if !ok {
		return nil, false
	}
	if !strings.EqualFold(lk.TopicName, topicName) || !strings.EqualFold(lk.SubName, subName) {
		return nil, false
	}
	if time.Now().UTC().After(lk.ExpiresAt) {
		return nil, false
	}
	return lk, true
}

func (b *Backend) clearDeliveryCount(subShort, evID string) {
	b.mu.Lock()
	delete(b.deliveryCounts, subShort+"\x00"+evID)
	b.mu.Unlock()
}

func encodeEgV1Token(subShort, ackID string) string {
	payload := subShort + "\x00" + ackID + "\x00" + uuid.NewString()
	return "EgV1." + base64.RawURLEncoding.EncodeToString([]byte(payload))
}

func tokenLostEntry(tok string) FailedLockToken {
	return FailedLockToken{
		LockToken: tok,
		Error: LockTokenError{
			Code:    "TokenLost",
			Message: "Lock token has expired or is invalid.",
		},
	}
}

func failedEntryFromErr(tok string, err error) FailedLockToken {
	de := errmap.FromError(err)
	code := de.Code
	if code == "" {
		code = "TokenLost"
	}
	return FailedLockToken{
		LockToken: tok,
		Error: LockTokenError{
			Code:    code,
			Message: errmap.SanitizeWireMessage(de.Message),
		},
	}
}

func (b *Backend) enrichActorAndTrace(ctx context.Context, events []CloudEvent, httpTraceparent string) []CloudEvent {
	actor := ""
	if p, ok := auth.PrincipalFromContext(ctx); ok && p != nil {
		actor = p.ActorLabel()
	}
	out := make([]CloudEvent, len(events))
	for i, ce := range events {
		if actor != "" || httpTraceparent != "" {
			if ce.Extensions == nil {
				ce.Extensions = make(map[string]any)
			}
			if actor != "" && ce.ExtensionString("actorsubject") == "" {
				ce.Extensions["actorsubject"] = actor
			}
			if httpTraceparent != "" && ce.ExtensionString("traceparent") == "" {
				ce.Extensions["traceparent"] = httpTraceparent
			}
		}
		out[i] = ce
	}
	return out
}

func auditAttrsFromContext(ctx context.Context, ce CloudEvent) map[string]string {
	attrs := make(map[string]string)
	if p, ok := auth.PrincipalFromContext(ctx); ok && p != nil {
		if actor := p.ActorLabel(); actor != "" {
			attrs = audit.InjectPubSubAuditAttributes(attrs, actor)
		}
	}
	if ce.ID != "" {
		attrs["ce-id"] = ce.ID
	}
	if ce.Type != "" {
		attrs["ce-type"] = ce.Type
	}
	if ce.Subject != "" {
		attrs["ce-subject"] = ce.Subject
	}
	if dt := ce.ExtensionString("egdomaintopic"); dt != "" {
		attrs["egdomaintopic"] = dt
	}
	return attrs
}

func (b *Backend) publishToMockGCPEventarc(ctx context.Context, gcpBus string, events []CloudEvent) error {
	payload := struct {
		Events []CloudEvent `json:"events"`
	}{
		Events: events,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	endpoint := fmt.Sprintf("%s/v1/projects/%s/locations/%s/messageBuses/%s:publishEvents",
		b.cfg.MockGCPEndpoint, b.cfg.GCPProjectID, b.cfg.GCPRegion, gcpBus)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if attr, ok := audit.AttributionFromContext(ctx); ok {
		attr.InjectHTTPHeaders(req.Header, false)
	}
	for _, ev := range events {
		if tp := ev.ExtensionString("traceparent"); tp != "" {
			req.Header.Set("traceparent", tp)
			break
		}
	}

	resp, err := b.httpClient.Do(req)
	if err != nil {
		return &errmap.DomainError{
			Kind:       errmap.KindUnavailable,
			Code:       "ServiceUnavailable",
			HTTPStatus: http.StatusServiceUnavailable,
			Message:    "downstream eventarc publish unavailable",
			Cause:      err,
		}
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 16<<10))
	if resp.StatusCode == http.StatusTooManyRequests {
		return &errmap.DomainError{
			Kind:       errmap.KindThrottled,
			Code:       "TooManyRequests",
			HTTPStatus: http.StatusTooManyRequests,
			RetryAfter: time.Second,
			Message:    "downstream eventarc rate limit exceeded",
		}
	}
	if resp.StatusCode >= 500 {
		return &errmap.DomainError{
			Kind:       errmap.KindUnavailable,
			Code:       "ServiceUnavailable",
			HTTPStatus: http.StatusServiceUnavailable,
			Message:    "downstream eventarc publish failed",
		}
	}
	if resp.StatusCode == http.StatusNotFound {
		return &errmap.DomainError{
			Kind:       errmap.KindNotFound,
			Code:       "ResourceNotFound",
			HTTPStatus: http.StatusNotFound,
			Message:    "target Eventarc messageBus not found",
		}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return &errmap.DomainError{
			Kind:       errmap.KindInternal,
			Code:       "InternalServerError",
			HTTPStatus: http.StatusInternalServerError,
			Message:    "downstream eventarc publish rejected request",
		}
	}
	return nil
}

func (b *Backend) fanoutToServiceBus(ctx context.Context, t *topicRecord, events []CloudEvent, fwd ForwardAuthHeaders) {
	matched := events
	if t.FanoutFilter != nil {
		matched = make([]CloudEvent, 0, len(events))
		for _, ce := range events {
			if t.FanoutFilter.Matches(ce) {
				matched = append(matched, ce)
			}
		}
	}
	if len(matched) == 0 {
		return
	}
	if b.cfg.PubSubEmulatorHost != "" && t.FanoutPubSubTopic != "" {
		publishedAll := true
		for _, ce := range matched {
			attrs := auditAttrsFromContext(ctx, ce)
			if err := b.driver.Publish(ctx, t.FanoutPubSubTopic, ce, attrs); err != nil {
				publishedAll = false
			}
		}
		if publishedAll {
			return
		}
	}
	if b.cfg.ServiceBusEndpoint == "" || t.FanoutSBQueue == "" {
		return
	}
	for _, ce := range matched {
		raw, err := json.Marshal(ce)
		if err != nil {
			continue
		}
		sendCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		url := fmt.Sprintf("%s/%s/messages", b.cfg.ServiceBusEndpoint, t.FanoutSBQueue)
		req, err := http.NewRequestWithContext(sendCtx, http.MethodPost, url, bytes.NewReader(raw))
		if err != nil {
			cancel()
			continue
		}
		req.Header.Set("Content-Type", "application/json")
		if ce.ID != "" {
			if bp, err := json.Marshal(map[string]string{"MessageId": ce.ID}); err == nil {
				req.Header.Set("BrokerProperties", string(bp))
			}
		}
		if fwd.Authorization != "" {
			req.Header.Set("Authorization", fwd.Authorization)
		}
		if fwd.ActorToken != "" {
			req.Header.Set(auth.HeaderBridgeActorToken, fwd.ActorToken)
		}
		if fwd.Traceparent != "" {
			req.Header.Set("traceparent", fwd.Traceparent)
		}
		if attr, ok := audit.AttributionFromContext(ctx); ok {
			attr.InjectHTTPHeaders(req.Header, false)
		}
		resp, err := b.sbClient.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
			_ = resp.Body.Close()
		}
		cancel()
	}
}

func (b *Backend) recordPublishedMetric(topic string, n int) {
	if b.cfg.Metrics != nil && n > 0 {
		b.cfg.Metrics.RecordRequest(b.cfg.BridgeName, "eventgrid.Publish."+topic, http.StatusOK, b.driver.BackendName())
	}
}

func mapBackendError(err error) error {
	if err == nil {
		return nil
	}
	if de, ok := err.(*errmap.DomainError); ok {
		return de
	}
	st, ok := status.FromError(err)
	if !ok {
		return &errmap.DomainError{
			Kind:       errmap.KindUnavailable,
			Origin:     errmap.OriginGCPBackend,
			HTTPStatus: http.StatusServiceUnavailable,
			Code:       "ServiceUnavailable",
			Message:    errmap.SanitizeWireMessage(err.Error()),
			Cause:      err,
		}
	}
	switch st.Code() {
	case codes.NotFound:
		return &errmap.DomainError{
			Kind:       errmap.KindNotFound,
			Origin:     errmap.OriginGCPBackend,
			HTTPStatus: http.StatusNotFound,
			Code:       "ResourceNotFound",
			Message:    errmap.SanitizeWireMessage(st.Message()),
			Cause:      err,
		}
	case codes.PermissionDenied:
		return &errmap.DomainError{
			Kind:       errmap.KindPermissionDenied,
			Origin:     errmap.OriginGCPIAM,
			HTTPStatus: http.StatusForbidden,
			Code:       "Forbidden",
			Message:    errmap.SanitizeWireMessage(st.Message()),
			Cause:      err,
		}
	case codes.Unauthenticated:
		return &errmap.DomainError{
			Kind:       errmap.KindUnauthenticated,
			Origin:     errmap.OriginGCPIAM,
			HTTPStatus: http.StatusUnauthorized,
			Code:       "Unauthorized",
			Message:    errmap.SanitizeWireMessage(st.Message()),
			Cause:      err,
		}
	case codes.ResourceExhausted:
		return &errmap.DomainError{
			Kind:       errmap.KindThrottled,
			Origin:     errmap.OriginGCPQuota,
			HTTPStatus: http.StatusTooManyRequests,
			Code:       "TooManyRequests",
			RetryAfter: time.Second,
			Message:    errmap.SanitizeWireMessage(st.Message()),
			Cause:      err,
		}
	case codes.InvalidArgument:
		return badRequestErr(errmap.SanitizeWireMessage(st.Message()))
	default:
		return &errmap.DomainError{
			Kind:       errmap.KindUnavailable,
			Origin:     errmap.OriginGCPBackend,
			HTTPStatus: http.StatusServiceUnavailable,
			Code:       "ServiceUnavailable",
			Message:    errmap.SanitizeWireMessage(st.Message()),
			Cause:      err,
		}
	}
}

func badRequestErr(msg string) *errmap.DomainError {
	return &errmap.DomainError{
		Kind:       errmap.KindInvalidArgument,
		HTTPStatus: http.StatusBadRequest,
		Code:       "BadRequest",
		Message:    msg,
	}
}

package lease

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"

	"github.com/google/uuid"
)

const (
	// DefaultRenewInterval is the 8-minute heartbeat before the 600s Pub/Sub cap.
	DefaultRenewInterval = 480 * time.Second
	// DefaultExtendDuration is the maximum single Pub/Sub ModifyAckDeadline (600s).
	DefaultExtendDuration = 600 * time.Second
	// DefaultMaxLifetime is the 12-hour SQS maximum VisibilityTimeout (43,200s).
	DefaultMaxLifetime = 12 * time.Hour
	// DefaultRenewTimeout bounds each ModifyAckDeadline RPC attempt.
	DefaultRenewTimeout = 15 * time.Second
	// DefaultMaxConsecutiveErrors is the consecutive renewal failure limit before eviction.
	DefaultMaxConsecutiveErrors = 3
	// DefaultMaxConcurrentRenewals bounds parallel renewal RPCs.
	DefaultMaxConcurrentRenewals = 64
)

var (
	ErrManagerClosed      = errors.New("lease: manager is shut down")
	ErrInvalidLease       = errors.New("lease: invalid lease parameters")
	ErrInvalidDuration    = errors.New("lease: duration must be positive")
	ErrExceedsMaxLifetime = errors.New("lease: duration exceeds max lifetime")
	ErrLeaseAlreadyExists = errors.New("lease: lease ID already active")
	ErrLeaseNotFound      = errors.New("lease: lease ID not found")
	ErrMissingCallback    = errors.New("lease: ModifyAckDeadline callback is required")
)

// ActiveLeaseMetrics structurally matches *telemetry.Metrics without import cycles.
type ActiveLeaseMetrics interface {
	IncActiveLeases(bridge string)
	DecActiveLeases(bridge string)
	SetActiveLeases(bridge string, count float64)
}

// StopReason explains why a managed lease terminated.
type StopReason string

const (
	StopReasonReleased      StopReason = "released"
	StopReasonExpired       StopReason = "expired"
	StopReasonTombstoned    StopReason = "tombstoned"
	StopReasonRenewalFailed StopReason = "renewal_failed"
	StopReasonShutdown      StopReason = "shutdown"
)

// LeaseInfo is an immutable snapshot of a managed lease.
type LeaseInfo struct {
	LeaseID      string
	Subscription string
	AckID        string
	AcquiredAt   time.Time
	ExpiresAt    time.Time
	Metadata     map[string]string
}

func cloneLeaseInfo(in LeaseInfo) LeaseInfo {
	out := in
	if in.Metadata != nil {
		out.Metadata = maps.Clone(in.Metadata)
	}
	return out
}

// AcquireRequest specifies parameters for acquiring a managed background lease.
type AcquireRequest struct {
	// LeaseID optionally specifies the lease identifier. Auto-generated UUIDv4 if empty.
	LeaseID string
	// Subscription identifies the backing Pub/Sub subscription.
	Subscription string
	// AckID is required and identifies the Pub/Sub message acknowledgement handle.
	AckID string
	// Duration is required and must be > 0 and <= Config.MaxLifetime.
	Duration time.Duration
	// InitialExtend invokes ModifyAckDeadline synchronously before registering
	// the lease in the background scheduler when true.
	InitialExtend bool
	// Metadata holds optional caller metadata (defensively shallow-copied).
	Metadata map[string]string
}

// ModifyAckDeadlineFunc performs the backend Pub/Sub ModifyAckDeadline RPC.
type ModifyAckDeadlineFunc func(ctx context.Context, lease LeaseInfo, extend time.Duration) error

// Config configures a Manager.
type Config struct {
	BridgeName            string
	RenewInterval         time.Duration
	ExtendDuration        time.Duration
	MaxLifetime           time.Duration
	RenewTimeout          time.Duration
	TombstoneTTL          time.Duration
	MaxConsecutiveErrors  int
	MaxConcurrentRenewals int
	ModifyAckDeadline     ModifyAckDeadlineFunc
	TombstoneStore        TombstoneStore
	Metrics               ActiveLeaseMetrics
	OnStop                func(lease LeaseInfo, reason StopReason, err error)
	Clock                 func() time.Time
}

type backgroundRenewalKey struct{}

// IsBackgroundRenewal reports whether ctx belongs to a background lease renewal
// attempt (as opposed to a synchronous InitialExtend during Acquire).
func IsBackgroundRenewal(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(backgroundRenewalKey{}).(bool)
	return v
}

// NeedsBackgroundLease reports whether duration exceeds the single-RPC deadline
// cap (defaults to DefaultExtendDuration / 600s when singleExtendCap <= 0).
func NeedsBackgroundLease(duration, singleExtendCap time.Duration) bool {
	if singleExtendCap <= 0 {
		singleExtendCap = DefaultExtendDuration
	}
	return duration > singleExtendCap
}

type activeLease struct {
	info              LeaseInfo
	nextRenewAt       time.Time
	heapIndex         int
	inFlight          bool
	removed           bool
	consecutiveErrors int
	ctx               context.Context
	cancel            context.CancelFunc
}

type leaseHeap []*activeLease

func (h leaseHeap) Len() int           { return len(h) }
func (h leaseHeap) Less(i, j int) bool { return h[i].nextRenewAt.Before(h[j].nextRenewAt) }
func (h leaseHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].heapIndex = i
	h[j].heapIndex = j
}
func (h *leaseHeap) Push(x any) {
	item := x.(*activeLease)
	item.heapIndex = len(*h)
	*h = append(*h, item)
}
func (h *leaseHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	item.heapIndex = -1
	*h = old[:n-1]
	return item
}

// Manager maintains active leases in a single min-heap scheduler and performs
// bounded concurrent heartbeat renewals until release, expiry, tombstone, error
// threshold, or Shutdown.
type Manager struct {
	cfg   Config
	clock func() time.Time

	mu     sync.Mutex
	closed bool
	leases map[string]*activeLease
	heap   leaseHeap

	wakeCh   chan struct{}
	stopCh   chan struct{}
	stopOnce sync.Once
	sem      chan struct{}
	wg       sync.WaitGroup
}

// NewManager validates cfg, initializes the active lease gauge to 0, and starts
// the single background min-heap scheduler goroutine.
func NewManager(cfg Config) (*Manager, error) {
	if cfg.ModifyAckDeadline == nil {
		return nil, ErrMissingCallback
	}
	if cfg.RenewInterval < 0 || cfg.ExtendDuration < 0 || cfg.MaxLifetime < 0 || cfg.RenewTimeout < 0 || cfg.TombstoneTTL < 0 {
		return nil, fmt.Errorf("%w: durations cannot be negative", ErrInvalidDuration)
	}
	if cfg.RenewInterval == 0 {
		cfg.RenewInterval = DefaultRenewInterval
	}
	if cfg.ExtendDuration == 0 {
		cfg.ExtendDuration = DefaultExtendDuration
	}
	if cfg.MaxLifetime == 0 {
		cfg.MaxLifetime = DefaultMaxLifetime
	}
	if cfg.RenewTimeout == 0 {
		cfg.RenewTimeout = DefaultRenewTimeout
	}
	if cfg.MaxConsecutiveErrors <= 0 {
		cfg.MaxConsecutiveErrors = DefaultMaxConsecutiveErrors
	}
	if cfg.MaxConcurrentRenewals <= 0 {
		cfg.MaxConcurrentRenewals = DefaultMaxConcurrentRenewals
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}

	m := &Manager{
		cfg:    cfg,
		clock:  clock,
		leases: make(map[string]*activeLease),
		wakeCh: make(chan struct{}, 1),
		stopCh: make(chan struct{}),
		sem:    make(chan struct{}, cfg.MaxConcurrentRenewals),
	}
	if m.cfg.Metrics != nil {
		m.cfg.Metrics.SetActiveLeases(m.cfg.BridgeName, 0)
	}

	m.wg.Add(1)
	go m.schedulerLoop()
	return m, nil
}

// Acquire registers a new lease in the background scheduler.
func (m *Manager) Acquire(ctx context.Context, req AcquireRequest) (LeaseInfo, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if req.AckID == "" {
		return LeaseInfo{}, fmt.Errorf("%w: AckID is required", ErrInvalidLease)
	}
	if req.Duration <= 0 {
		return LeaseInfo{}, ErrInvalidDuration
	}
	if req.Duration > m.cfg.MaxLifetime {
		return LeaseInfo{}, fmt.Errorf("%w: %v > %v", ErrExceedsMaxLifetime, req.Duration, m.cfg.MaxLifetime)
	}

	leaseID := req.LeaseID
	if leaseID == "" {
		leaseID = uuid.NewString()
	}

	now := m.clock()
	info := LeaseInfo{
		LeaseID:      leaseID,
		Subscription: req.Subscription,
		AckID:        req.AckID,
		AcquiredAt:   now,
		ExpiresAt:    now.Add(req.Duration),
	}
	if req.Metadata != nil {
		info.Metadata = maps.Clone(req.Metadata)
	}

	if req.InitialExtend {
		m.mu.Lock()
		if m.closed {
			m.mu.Unlock()
			return LeaseInfo{}, ErrManagerClosed
		}
		if _, exists := m.leases[leaseID]; exists {
			m.mu.Unlock()
			return LeaseInfo{}, ErrLeaseAlreadyExists
		}
		m.mu.Unlock()

		extend := min(m.cfg.ExtendDuration, req.Duration)
		if err := m.cfg.ModifyAckDeadline(ctx, cloneLeaseInfo(info), extend); err != nil {
			return LeaseInfo{}, err
		}
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return LeaseInfo{}, ErrManagerClosed
	}
	if _, exists := m.leases[leaseID]; exists {
		m.mu.Unlock()
		return LeaseInfo{}, ErrLeaseAlreadyExists
	}

	leaseCtx, cancel := context.WithCancel(context.Background())
	next := now.Add(m.cfg.RenewInterval)
	if next.After(info.ExpiresAt) {
		next = info.ExpiresAt
	}
	al := &activeLease{
		info:        info,
		nextRenewAt: next,
		heapIndex:   -1,
		ctx:         leaseCtx,
		cancel:      cancel,
	}
	m.insertLocked(al)
	m.mu.Unlock()

	m.signalScheduler()
	return cloneLeaseInfo(info), nil
}

// Update adjusts the remaining lifetime of an active lease.
// Calling Update with newDuration <= 0 acts as an immediate Release (NACK).
func (m *Manager) Update(ctx context.Context, leaseID string, newDuration time.Duration) (LeaseInfo, error) {
	if leaseID == "" {
		return LeaseInfo{}, ErrInvalidLease
	}
	if newDuration <= 0 {
		if err := m.Release(ctx, leaseID); err != nil {
			return LeaseInfo{}, err
		}
		return LeaseInfo{}, nil
	}
	if newDuration > m.cfg.MaxLifetime {
		return LeaseInfo{}, fmt.Errorf("%w: %v > %v", ErrExceedsMaxLifetime, newDuration, m.cfg.MaxLifetime)
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return LeaseInfo{}, ErrManagerClosed
	}
	al, ok := m.leases[leaseID]
	if !ok {
		m.mu.Unlock()
		return LeaseInfo{}, ErrLeaseNotFound
	}
	now := m.clock()
	al.info.ExpiresAt = now.Add(newDuration)
	next := now.Add(m.cfg.RenewInterval)
	if next.After(al.info.ExpiresAt) {
		next = al.info.ExpiresAt
	}
	al.nextRenewAt = next
	if al.heapIndex >= 0 {
		heap.Fix(&m.heap, al.heapIndex)
	}
	snapshot := cloneLeaseInfo(al.info)
	m.mu.Unlock()

	m.signalScheduler()
	return snapshot, nil
}

// Release idempotently stops renewal for leaseID and writes a distributed
// tombstone (if TombstoneStore is configured) even when leaseID is owned by a
// different replica.
func (m *Manager) Release(ctx context.Context, leaseID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if leaseID == "" {
		return ErrInvalidLease
	}

	m.mu.Lock()
	al, removed := m.removeLocked(leaseID)
	var (
		snapshot LeaseInfo
		ttl      = m.cfg.MaxLifetime
		onStop   = m.cfg.OnStop
	)
	if m.cfg.TombstoneTTL > 0 {
		ttl = m.cfg.TombstoneTTL
		if removed {
			snapshot = cloneLeaseInfo(al.info)
		}
	} else if removed {
		snapshot = cloneLeaseInfo(al.info)
		if rem := al.info.ExpiresAt.Sub(m.clock()); rem > 0 {
			ttl = rem
		}
	}
	m.mu.Unlock()

	if removed {
		m.signalScheduler()
		if onStop != nil {
			onStop(snapshot, StopReasonReleased, nil)
		}
	}

	if m.cfg.TombstoneStore != nil {
		if err := m.cfg.TombstoneStore.MarkTombstoned(ctx, leaseID, ttl); err != nil {
			return err
		}
	}
	return nil
}

// Get returns a snapshot of the active lease for leaseID, if present.
func (m *Manager) Get(leaseID string) (LeaseInfo, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	al, ok := m.leases[leaseID]
	if !ok {
		return LeaseInfo{}, false
	}
	return cloneLeaseInfo(al.info), true
}

// ActiveCount returns the current number of active managed leases.
func (m *Manager) ActiveCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.leases)
}

// Shutdown idempotently cancels all active leases (immediately bringing the
// active lease gauge to 0), stops the background scheduler, and waits for all
// in-flight renewal goroutines to finish or ctx to expire.
func (m *Manager) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	m.mu.Lock()
	var stopped []LeaseInfo
	if !m.closed {
		m.closed = true
		stopped = make([]LeaseInfo, 0, len(m.leases))
		ids := make([]string, 0, len(m.leases))
		for id := range m.leases {
			ids = append(ids, id)
		}
		for _, id := range ids {
			if al, ok := m.removeLocked(id); ok {
				stopped = append(stopped, cloneLeaseInfo(al.info))
			}
		}
	}
	onStop := m.cfg.OnStop
	m.mu.Unlock()

	m.stopOnce.Do(func() {
		close(m.stopCh)
	})

	if onStop != nil {
		for _, info := range stopped {
			onStop(info, StopReasonShutdown, nil)
		}
	}

	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *Manager) insertLocked(al *activeLease) {
	m.leases[al.info.LeaseID] = al
	heap.Push(&m.heap, al)
	if m.cfg.Metrics != nil {
		m.cfg.Metrics.IncActiveLeases(m.cfg.BridgeName)
	}
}

func (m *Manager) removeLocked(leaseID string) (*activeLease, bool) {
	al, ok := m.leases[leaseID]
	if !ok {
		return nil, false
	}
	delete(m.leases, leaseID)
	if al.heapIndex >= 0 {
		heap.Remove(&m.heap, al.heapIndex)
	}
	al.removed = true
	al.cancel()
	if m.cfg.Metrics != nil {
		m.cfg.Metrics.DecActiveLeases(m.cfg.BridgeName)
	}
	return al, true
}

func (m *Manager) signalScheduler() {
	select {
	case m.wakeCh <- struct{}{}:
	default:
	}
}

func (m *Manager) schedulerLoop() {
	defer m.wg.Done()

	var timer *time.Timer
	stopTimer := func() {
		if timer != nil {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}
	}
	defer stopTimer()

	for {
		var (
			due     []*activeLease
			expired []LeaseInfo
			waitDur time.Duration
			hasWait bool
		)

		m.mu.Lock()
		if m.closed {
			m.mu.Unlock()
			return
		}
		now := m.clock()
		for len(m.heap) > 0 {
			top := m.heap[0]
			if top.nextRenewAt.After(now) {
				waitDur = top.nextRenewAt.Sub(now)
				hasWait = true
				break
			}
			al := heap.Pop(&m.heap).(*activeLease)
			if al.removed {
				continue
			}
			if !now.Before(al.info.ExpiresAt) {
				if _, ok := m.removeLocked(al.info.LeaseID); ok {
					expired = append(expired, cloneLeaseInfo(al.info))
				}
				continue
			}
			al.inFlight = true
			due = append(due, al)
		}
		onStop := m.cfg.OnStop
		m.mu.Unlock()

		if onStop != nil {
			for _, info := range expired {
				onStop(info, StopReasonExpired, nil)
			}
		}

		for _, al := range due {
			// Acquire bounded concurrency semaphore while respecting shutdown.
			select {
			case m.sem <- struct{}{}:
			case <-m.stopCh:
				return
			}
			m.wg.Add(1)
			go m.renewWorker(al)
		}

		if hasWait {
			if timer == nil {
				timer = time.NewTimer(waitDur)
			} else {
				stopTimer()
				timer.Reset(waitDur)
			}
			select {
			case <-m.stopCh:
				return
			case <-m.wakeCh:
			case <-timer.C:
			}
		} else {
			select {
			case <-m.stopCh:
				return
			case <-m.wakeCh:
			}
		}
	}
}

func (m *Manager) renewWorker(al *activeLease) {
	defer func() {
		<-m.sem
		m.wg.Done()
	}()

	m.mu.Lock()
	if m.closed || al.removed {
		m.mu.Unlock()
		return
	}
	now := m.clock()
	remaining := al.info.ExpiresAt.Sub(now)
	if remaining <= 0 {
		snapshot := cloneLeaseInfo(al.info)
		_, removed := m.removeLocked(al.info.LeaseID)
		onStop := m.cfg.OnStop
		m.mu.Unlock()
		if removed && onStop != nil {
			onStop(snapshot, StopReasonExpired, nil)
		}
		return
	}
	extend := min(m.cfg.ExtendDuration, remaining)
	snapshot := cloneLeaseInfo(al.info)
	leaseCtx := al.ctx
	m.mu.Unlock()

	rpcCtx, cancel := context.WithTimeout(leaseCtx, m.cfg.RenewTimeout)
	defer cancel()

	// Check distributed tombstone BEFORE invoking ModifyAckDeadline.
	if m.cfg.TombstoneStore != nil {
		tombstoned, err := m.cfg.TombstoneStore.IsTombstoned(rpcCtx, snapshot.LeaseID)
		if err == nil && tombstoned {
			m.mu.Lock()
			_, removed := m.removeLocked(snapshot.LeaseID)
			onStop := m.cfg.OnStop
			m.mu.Unlock()
			if removed && onStop != nil {
				onStop(snapshot, StopReasonTombstoned, nil)
			}
			return
		}
	}

	err := m.cfg.ModifyAckDeadline(context.WithValue(rpcCtx, backgroundRenewalKey{}, true), snapshot, extend)

	m.mu.Lock()
	al.inFlight = false
	if m.closed || al.removed {
		m.mu.Unlock()
		return
	}
	afterNow := m.clock()
	if err != nil {
		al.consecutiveErrors++
		if al.consecutiveErrors >= m.cfg.MaxConsecutiveErrors {
			stoppedInfo := cloneLeaseInfo(al.info)
			_, removed := m.removeLocked(al.info.LeaseID)
			onStop := m.cfg.OnStop
			m.mu.Unlock()
			if removed && onStop != nil {
				onStop(stoppedInfo, StopReasonRenewalFailed, err)
			}
			return
		}
		retryDelay := m.cfg.RenewInterval / 2
		if retryDelay <= 0 {
			retryDelay = time.Millisecond
		}
		next := afterNow.Add(retryDelay)
		if next.After(al.info.ExpiresAt) {
			next = al.info.ExpiresAt
		}
		al.nextRenewAt = next
		heap.Push(&m.heap, al)
		m.mu.Unlock()
		m.signalScheduler()
		return
	}

	al.consecutiveErrors = 0
	if !afterNow.Before(al.info.ExpiresAt) {
		stoppedInfo := cloneLeaseInfo(al.info)
		_, removed := m.removeLocked(al.info.LeaseID)
		onStop := m.cfg.OnStop
		m.mu.Unlock()
		if removed && onStop != nil {
			onStop(stoppedInfo, StopReasonExpired, nil)
		}
		return
	}
	next := afterNow.Add(m.cfg.RenewInterval)
	if next.After(al.info.ExpiresAt) {
		next = al.info.ExpiresAt
	}
	al.nextRenewAt = next
	heap.Push(&m.heap, al)
	m.mu.Unlock()
	m.signalScheduler()
}

package servicebus

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

var (
	ErrMessageLockLost = errors.New("servicebus: message lock lost or expired")
	ErrPopReceiptBad   = errors.New("servicebus: pop receipt mismatch or not found")
)

// LockEntry tracks an active or settled PeekLock message lock.
type LockEntry struct {
	LockToken      string
	UUID           uuid.UUID
	DotNetGUID     [16]byte
	Entity         string
	SubPath        string
	AckID          string
	SequenceNumber int64
	Message        Message
	LockedUntil    time.Time
	Settled        bool
	LinkID         string
	SessionID      string
}

// LockRegistry manages RFC 4122 <-> .NET mixed-endian Guid lock tokens and monotonic
// sequence numbers, retaining settled tombstones so duplicate settlements return 410 Gone.
type LockRegistry struct {
	mu      sync.RWMutex
	entries map[string]*LockEntry
	byLink  map[string]map[string]struct{}
	seqCtr  atomic.Int64
	clock   func() time.Time
}

// NewLockRegistry constructs a LockRegistry.
func NewLockRegistry(clock func() time.Time) *LockRegistry {
	if clock == nil {
		clock = time.Now
	}
	return &LockRegistry{
		entries: make(map[string]*LockEntry),
		byLink:  make(map[string]map[string]struct{}),
		clock:   clock,
	}
}

// NextSequenceNumber returns a strictly monotonic 64-bit sequence number.
func (r *LockRegistry) NextSequenceNumber() int64 {
	nowMicro := r.clock().UTC().UnixMicro()
	cnt := r.seqCtr.Add(1) & 0xfff
	seq := (nowMicro << 12) | cnt
	if seq <= 0 {
		seq = r.seqCtr.Add(1)
	}
	return seq
}

// Acquire registers a new PeekLock entry with UUIDv4 and 16-byte mixed-endian .NET Guid bytes.
func (r *LockRegistry) Acquire(entity, subPath, ackID string, msg Message, ttl time.Duration, linkID string) *LockEntry {
	if ttl <= 0 {
		ttl = DefaultLockDuration
	}
	u := uuid.New()
	var uBytes [16]byte
	copy(uBytes[:], u[:])
	dotNet := protocol.UUIDToDotNetGUIDBytes(uBytes)
	tok := strings.ToLower(u.String())
	if msg.SequenceNumber == 0 {
		msg.SequenceNumber = r.NextSequenceNumber()
	}

	now := r.clock().UTC()
	entry := &LockEntry{
		LockToken:      tok,
		UUID:           u,
		DotNetGUID:     dotNet,
		Entity:         entity,
		SubPath:        subPath,
		AckID:          ackID,
		SequenceNumber: msg.SequenceNumber,
		Message:        msg,
		LockedUntil:    now.Add(ttl),
		LinkID:         linkID,
		SessionID:      msg.Properties.SessionId,
	}

	r.mu.Lock()
	r.entries[tok] = entry
	if linkID != "" {
		set := r.byLink[linkID]
		if set == nil {
			set = make(map[string]struct{})
			r.byLink[linkID] = set
		}
		set[tok] = struct{}{}
	}
	r.pruneExpiredLocked(now)
	r.mu.Unlock()
	return entry
}

// Settle atomically validates and marks lockToken settled.
// Returns 410 Gone (ErrMessageLockLost) if unknown, expired, or already settled.
func (r *LockRegistry) Settle(lockToken string) (*LockEntry, error) {
	norm := strings.ToLower(strings.TrimSpace(strings.Trim(lockToken, "{}")))
	if norm == "" {
		return nil, lockLostError("empty lock token")
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok := r.entries[norm]
	if !ok {
		return nil, lockLostError("lock token not found")
	}
	if entry.Settled {
		return nil, lockLostError("lock already settled")
	}
	now := r.clock().UTC()
	if !now.Before(entry.LockedUntil) {
		entry.Settled = true
		return nil, lockLostError("lock expired")
	}
	entry.Settled = true
	if entry.LinkID != "" {
		if set, exists := r.byLink[entry.LinkID]; exists {
			delete(set, norm)
		}
	}
	cp := *entry
	return &cp, nil
}

// Renew extends lockToken's expiry by ttl if active and unsettled.
func (r *LockRegistry) Renew(lockToken string, ttl time.Duration) (*LockEntry, error) {
	norm := strings.ToLower(strings.TrimSpace(strings.Trim(lockToken, "{}")))
	if ttl <= 0 {
		ttl = DefaultLockDuration
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok := r.entries[norm]
	if !ok || entry.Settled {
		return nil, lockLostError("lock token missing or already settled")
	}
	now := r.clock().UTC()
	if !now.Before(entry.LockedUntil) {
		entry.Settled = true
		return nil, lockLostError("lock expired")
	}
	entry.LockedUntil = now.Add(ttl)
	cp := *entry
	return &cp, nil
}

// Get returns a copy of an active (unsettled, unexpired) LockEntry.
func (r *LockRegistry) Get(lockToken string) (*LockEntry, error) {
	norm := strings.ToLower(strings.TrimSpace(strings.Trim(lockToken, "{}")))
	r.mu.RLock()
	defer r.mu.RUnlock()
	entry, ok := r.entries[norm]
	if !ok || entry.Settled || !r.clock().UTC().Before(entry.LockedUntil) {
		return nil, lockLostError("lock token invalid or expired")
	}
	cp := *entry
	return &cp, nil
}

// ReleaseLinkLocks settles and returns all active unsettled locks held by linkID
// so closing an AMQP receiver link cleanly abandons unacknowledged deliveries.
func (r *LockRegistry) ReleaseLinkLocks(linkID string) []LockEntry {
	if linkID == "" {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	set, ok := r.byLink[linkID]
	if !ok {
		return nil
	}
	delete(r.byLink, linkID)
	var out []LockEntry
	for tok := range set {
		if entry, exists := r.entries[tok]; exists && !entry.Settled {
			entry.Settled = true
			out = append(out, *entry)
		}
	}
	return out
}

func (r *LockRegistry) pruneExpiredLocked(now time.Time) {
	if len(r.entries) < 4096 {
		return
	}
	cutoff := now.Add(-15 * time.Minute)
	for k, e := range r.entries {
		if e.Settled && e.LockedUntil.Before(cutoff) {
			delete(r.entries, k)
		}
	}
}

func lockLostError(msg string) error {
	return &errmap.DomainError{
		Kind:       errmap.KindLockLost,
		HTTPStatus: 410,
		Code:       "com.microsoft:MessageLockLostError",
		Message:    msg,
		Cause:      ErrMessageLockLost,
	}
}

// PopReceiptEntry tracks an Azure Queue Storage message pop receipt.
type PopReceiptEntry struct {
	Queue           string
	MessageID       string
	AckID           string
	MessageText     string
	PrevMessageText string
	DequeueCount    int
	PopReceipt      string
	InsertionTime   time.Time
	ExpirationTime  time.Time
	TimeNextVisible time.Time
	Consumed        bool
}

// PopReceiptRegistry manages Queue Storage PopReceipt rotation and validation.
type PopReceiptRegistry struct {
	mu      sync.Mutex
	byKey   map[string]*PopReceiptEntry // queue + "\x00" + msgID + "\x00" + popReceipt
	counter atomic.Uint64
	clock   func() time.Time
}

// NewPopReceiptRegistry constructs a PopReceiptRegistry.
func NewPopReceiptRegistry(clock func() time.Time) *PopReceiptRegistry {
	if clock == nil {
		clock = time.Now
	}
	return &PopReceiptRegistry{
		byKey: make(map[string]*PopReceiptEntry),
		clock: clock,
	}
}

func newPopReceiptToken(seq uint64) string {
	var rb [8]byte
	_, _ = rand.Read(rb[:])
	return fmt.Sprintf("AgAAAAM-%d-%s", seq, hex.EncodeToString(rb[:]))
}

// Issue registers a new PopReceipt for a Queue Storage message.
func (p *PopReceiptRegistry) Issue(entry PopReceiptEntry) PopReceiptEntry {
	seq := p.counter.Add(1)
	if entry.PopReceipt == "" {
		entry.PopReceipt = newPopReceiptToken(seq)
	}
	p.mu.Lock()
	p.byKey[popKey(entry.Queue, entry.MessageID, entry.PopReceipt)] = &entry
	p.mu.Unlock()
	return entry
}

// ValidateAndRotate atomically invalidates oldReceipt, updates visibility/text, and returns a new PopReceipt.
func (p *PopReceiptRegistry) ValidateAndRotate(queue, msgID, oldReceipt string, newAckID string, newText string, nextVisible time.Time) (PopReceiptEntry, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	k := popKey(queue, msgID, oldReceipt)
	cur, ok := p.byKey[k]
	if !ok || cur.Consumed {
		return PopReceiptEntry{}, ErrPopReceiptBad
	}
	cur.Consumed = true
	next := *cur
	next.PrevMessageText = cur.MessageText
	next.Consumed = false
	if newAckID != "" {
		next.AckID = newAckID
	}
	if newText != "" {
		next.MessageText = newText
	}
	next.TimeNextVisible = nextVisible
	next.PopReceipt = newPopReceiptToken(p.counter.Add(1))
	p.byKey[popKey(queue, msgID, next.PopReceipt)] = &next
	return next, nil
}

// ValidateAndConsume atomically consumes a PopReceipt for DELETE.
func (p *PopReceiptRegistry) ValidateAndConsume(queue, msgID, receipt string) (PopReceiptEntry, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	k := popKey(queue, msgID, receipt)
	cur, ok := p.byKey[k]
	if !ok || cur.Consumed {
		return PopReceiptEntry{}, ErrPopReceiptBad
	}
	cur.Consumed = true
	return *cur, nil
}

func popKey(queue, msgID, receipt string) string {
	return strings.ToLower(queue) + "\x00" + msgID + "\x00" + receipt
}

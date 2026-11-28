package lease

import (
	"context"
	"sync"
	"time"
)

// TombstoneStore enables distributed multi-replica ACK/NACK/cancel coordination.
// When Replica B receives DeleteMessage/Complete/Abandon for a lease owned by
// Replica A, Replica B writes a TTL tombstone so Replica A halts renewal before
// its next ModifyAckDeadline call.
type TombstoneStore interface {
	MarkTombstoned(ctx context.Context, leaseID string, ttl time.Duration) error
	IsTombstoned(ctx context.Context, leaseID string) (bool, error)
}

// MemoryTombstoneStore is a thread-safe in-memory TTL TombstoneStore suitable
// for single-replica sidecars, local emulators, and multi-manager unit tests.
type MemoryTombstoneStore struct {
	clock func() time.Time

	mu      sync.Mutex
	entries map[string]time.Time
}

// NewMemoryTombstoneStore constructs a MemoryTombstoneStore. If clock is nil,
// time.Now is used.
func NewMemoryTombstoneStore(clock func() time.Time) *MemoryTombstoneStore {
	if clock == nil {
		clock = time.Now
	}
	return &MemoryTombstoneStore{
		clock:   clock,
		entries: make(map[string]time.Time),
	}
}

// MarkTombstoned records a tombstone for leaseID valid for ttl.
func (s *MemoryTombstoneStore) MarkTombstoned(ctx context.Context, leaseID string, ttl time.Duration) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if leaseID == "" {
		return ErrInvalidLease
	}
	if ttl <= 0 {
		ttl = DefaultMaxLifetime
	}
	s.mu.Lock()
	s.entries[leaseID] = s.clock().Add(ttl)
	s.mu.Unlock()
	return nil
}

// IsTombstoned reports whether leaseID has an active (non-expired) tombstone.
func (s *MemoryTombstoneStore) IsTombstoned(ctx context.Context, leaseID string) (bool, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return false, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	exp, ok := s.entries[leaseID]
	if !ok {
		return false, nil
	}
	if !s.clock().Before(exp) {
		delete(s.entries, leaseID)
		return false, nil
	}
	return true, nil
}

// PurgeExpired removes expired tombstones and returns the count purged.
func (s *MemoryTombstoneStore) PurgeExpired() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.clock()
	removed := 0
	for id, exp := range s.entries {
		if !now.Before(exp) {
			delete(s.entries, id)
			removed++
		}
	}
	return removed
}

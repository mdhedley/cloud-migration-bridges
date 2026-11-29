package eventhubs

import (
	"fmt"
	"strings"
	"sync"
)

// EpochEvictor is invoked when an active exclusive receiver link is preempted by
// another link with an equal or higher com.microsoft:epoch.
type EpochEvictor func(reason string)

type epochEntry struct {
	linkID string
	epoch  int64
	evict  EpochEvictor
}

// EpochRegistry enforces exclusive per-(hub, consumerGroup, partition) receiver epoch fencing.
type EpochRegistry struct {
	mu      sync.Mutex
	entries map[string]epochEntry
}

// NewEpochRegistry constructs an EpochRegistry.
func NewEpochRegistry() *EpochRegistry {
	return &EpochRegistry{
		entries: make(map[string]epochEntry),
	}
}

func epochKey(hub, cg, partition string) string {
	return strings.ToLower(strings.TrimSpace(hub)) + "\x00" +
		strings.ToLower(strings.TrimSpace(cg)) + "\x00" +
		strings.TrimSpace(partition)
}

// Acquire registers a receiver link with epoch. If an existing link holds a higher
// epoch, Acquire returns linkStolenErr. If an existing link holds an equal or lower
// epoch, Acquire replaces it and returns its evictor callback (to be invoked after lock release).
func (r *EpochRegistry) Acquire(hub, cg, partition, linkID string, epoch int64, evict EpochEvictor) (EpochEvictor, string, error) {
	key := epochKey(hub, cg, partition)
	r.mu.Lock()
	defer r.mu.Unlock()

	if existing, ok := r.entries[key]; ok {
		if epoch < existing.epoch {
			return nil, "", linkStolenErr(existing.epoch, epoch)
		}
		reason := fmt.Sprintf("New receiver with higher epoch of '%d' is created hence current receiver with epoch '%d' is getting disconnected.", epoch, existing.epoch)
		r.entries[key] = epochEntry{
			linkID: linkID,
			epoch:  epoch,
			evict:  evict,
		}
		return existing.evict, reason, nil
	}

	r.entries[key] = epochEntry{
		linkID: linkID,
		epoch:  epoch,
		evict:  evict,
	}
	return nil, "", nil
}

// Release removes the epoch entry only if linkID still owns it.
func (r *EpochRegistry) Release(hub, cg, partition, linkID string) {
	key := epochKey(hub, cg, partition)
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.entries[key]; ok && existing.linkID == linkID {
		delete(r.entries, key)
	}
}

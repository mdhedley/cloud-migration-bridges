package history

import (
	"errors"
	"fmt"
	"maps"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	DefaultAccountCount       = 20
	DefaultInitialBalance     = int64(1000)
	DefaultTotalMass          = int64(20000)
	DefaultMaxLeaseDrainDelay = 3 * time.Second
)

// TransferRecord records a single atomic multi-key transfer attempt.
type TransferRecord struct {
	WorkerID            int
	From                string
	To                  string
	Delta               int64
	Committed           bool
	Canceled            bool
	TxItemsLen          int
	CancellationReasons []string
	// InsufficientBalance is optional ground truth when known deterministically
	// (used in unit tests and deterministic I-4 boundary probes).
	InsufficientBalance *bool
	Error               string
	StartedAt           time.Time
	EndedAt             time.Time
}

// CASRecord records a conditional compare-and-swap attempt.
type CASRecord struct {
	WorkerID      int
	Account       string
	TargetVersion int64
	TargetETag    string
	NextVersion   int64
	Committed     bool
	Conflict      bool
	Error         string
	StartedAt     time.Time
	EndedAt       time.Time
}

// SnapshotRecord captures a consistent snapshot across all accounts.
type SnapshotRecord struct {
	Source    string
	Balances  map[string]int64
	Versions  map[string]int64
	StartedAt time.Time
	EndedAt   time.Time
}

// NoSQLHistory records concurrent NoSQL operations and verifies invariants I-1..I-4.
type NoSQLHistory struct {
	mu             sync.Mutex
	accounts       []string
	accountSet     map[string]struct{}
	initialBalance int64
	expectedTotal  int64

	transfers     []TransferRecord
	casOps        []CASRecord
	snapshots     []SnapshotRecord
	finalBalances map[string]int64
	finalVersions map[string]int64
	hasFinal      bool
}

// NewNoSQLHistory initializes a NoSQLHistory for accounts starting at initialBalance.
func NewNoSQLHistory(accounts []string, initialBalance int64) *NoSQLHistory {
	acctCopy := append([]string(nil), accounts...)
	sort.Strings(acctCopy)
	acctSet := make(map[string]struct{}, len(acctCopy))
	for _, a := range acctCopy {
		acctSet[a] = struct{}{}
	}
	return &NoSQLHistory{
		accounts:       acctCopy,
		accountSet:     acctSet,
		initialBalance: initialBalance,
		expectedTotal:  int64(len(acctCopy)) * initialBalance,
	}
}

// RecordTransfer appends a transfer attempt safely from concurrent workers.
func (h *NoSQLHistory) RecordTransfer(rec TransferRecord) {
	cp := rec
	if len(rec.CancellationReasons) > 0 {
		cp.CancellationReasons = append([]string(nil), rec.CancellationReasons...)
	}
	if rec.InsufficientBalance != nil {
		v := *rec.InsufficientBalance
		cp.InsufficientBalance = &v
	}
	h.mu.Lock()
	h.transfers = append(h.transfers, cp)
	h.mu.Unlock()
}

// RecordCAS appends a CAS attempt safely from concurrent workers.
func (h *NoSQLHistory) RecordCAS(rec CASRecord) {
	h.mu.Lock()
	h.casOps = append(h.casOps, rec)
	h.mu.Unlock()
}

// RecordSnapshot appends a consistent snapshot read safely from concurrent workers.
func (h *NoSQLHistory) RecordSnapshot(snap SnapshotRecord) {
	cp := SnapshotRecord{
		Source:    snap.Source,
		Balances:  maps.Clone(snap.Balances),
		Versions:  maps.Clone(snap.Versions),
		StartedAt: snap.StartedAt,
		EndedAt:   snap.EndedAt,
	}
	h.mu.Lock()
	h.snapshots = append(h.snapshots, cp)
	h.mu.Unlock()
}

// SetFinalState records the final database state across all accounts.
func (h *NoSQLHistory) SetFinalState(balances map[string]int64, versions map[string]int64) {
	h.mu.Lock()
	h.finalBalances = maps.Clone(balances)
	h.finalVersions = maps.Clone(versions)
	h.hasFinal = true
	h.mu.Unlock()
}

// Stats returns counts of recorded operations for diagnostics.
func (h *NoSQLHistory) Stats() (committedTransfers, canceledTransfers, committedCAS, conflictCAS, snapshots int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, tr := range h.transfers {
		if tr.Committed {
			committedTransfers++
		} else if tr.Canceled {
			canceledTransfers++
		}
	}
	for _, c := range h.casOps {
		if c.Committed {
			committedCAS++
		} else if c.Conflict {
			conflictCAS++
		}
	}
	return committedTransfers, canceledTransfers, committedCAS, conflictCAS, len(h.snapshots)
}

// Verify checks invariants I-1, I-2, I-3, and I-4 over the recorded history.
func (h *NoSQLHistory) Verify() error {
	h.mu.Lock()
	defer h.mu.Unlock()

	var errs []error

	// Track expected final balances and versions from all committed writes.
	expectedBalances := make(map[string]int64, len(h.accounts))
	expectedVersions := make(map[string]int64, len(h.accounts))
	for _, acct := range h.accounts {
		expectedBalances[acct] = h.initialBalance
		expectedVersions[acct] = 1
	}

	// I-1 & I-2 & I-3 across every consistent snapshot.
	type orderedSnap struct {
		idx  int
		snap SnapshotRecord
	}
	ordered := make([]orderedSnap, 0, len(h.snapshots))
	for idx, snap := range h.snapshots {
		ordered = append(ordered, orderedSnap{idx: idx, snap: snap})
		if len(snap.Balances) != len(h.accounts) {
			errs = append(errs, fmt.Errorf("I-1 snapshot[%d] (%s): expected %d accounts, got %d",
				idx, snap.Source, len(h.accounts), len(snap.Balances)))
			continue
		}
		var sum int64
		for _, acct := range h.accounts {
			bal, ok := snap.Balances[acct]
			if !ok {
				errs = append(errs, fmt.Errorf("I-1 snapshot[%d] (%s): missing account %s", idx, snap.Source, acct))
				continue
			}
			if bal < 0 {
				errs = append(errs, fmt.Errorf("I-2 snapshot[%d] (%s): account %s has negative balance %d",
					idx, snap.Source, acct, bal))
			}
			sum += bal
			if ver, okV := snap.Versions[acct]; okV && ver < 1 {
				errs = append(errs, fmt.Errorf("I-3 snapshot[%d] (%s): account %s has invalid version %d (< 1)",
					idx, snap.Source, acct, ver))
			}
		}
		if sum != h.expectedTotal {
			errs = append(errs, fmt.Errorf("I-1 snapshot[%d] (%s): total mass=%d, want %d",
				idx, snap.Source, sum, h.expectedTotal))
		}
	}

	// I-3 causal version non-regression between strictly non-overlapping snapshots.
	for i := 0; i < len(ordered); i++ {
		s1 := ordered[i].snap
		if s1.EndedAt.IsZero() {
			continue
		}
		for j := 0; j < len(ordered); j++ {
			if i == j {
				continue
			}
			s2 := ordered[j].snap
			if s2.StartedAt.IsZero() || !s1.EndedAt.Before(s2.StartedAt) {
				continue
			}
			for _, acct := range h.accounts {
				v1, ok1 := s1.Versions[acct]
				v2, ok2 := s2.Versions[acct]
				if ok1 && ok2 && v2 < v1 {
					errs = append(errs, fmt.Errorf("I-3 snapshot[%d]->snapshot[%d]: account %s version regressed %d -> %d",
						ordered[i].idx, ordered[j].idx, acct, v1, v2))
				}
			}
		}
	}

	// Transfers: committed accounting + I-4 CancellationReasons fidelity.
	for idx, tr := range h.transfers {
		if tr.Committed && tr.Canceled {
			errs = append(errs, fmt.Errorf("transfer[%d]: cannot be both committed and canceled", idx))
		}
		if tr.Committed {
			if tr.Delta <= 0 {
				errs = append(errs, fmt.Errorf("I-2 transfer[%d]: committed non-positive delta %d", idx, tr.Delta))
			}
			if tr.From == tr.To {
				errs = append(errs, fmt.Errorf("transfer[%d]: self-transfer on %s", idx, tr.From))
			}
			if _, ok := h.accountSet[tr.From]; !ok {
				errs = append(errs, fmt.Errorf("transfer[%d]: unknown source account %q", idx, tr.From))
			}
			if _, ok := h.accountSet[tr.To]; !ok {
				errs = append(errs, fmt.Errorf("transfer[%d]: unknown dest account %q", idx, tr.To))
			}
			expectedBalances[tr.From] -= tr.Delta
			expectedBalances[tr.To] += tr.Delta
			expectedVersions[tr.From]++
			expectedVersions[tr.To]++
		}
		if tr.Canceled {
			if tr.TxItemsLen <= 0 {
				errs = append(errs, fmt.Errorf("I-4 transfer[%d]: canceled transfer missing TxItemsLen", idx))
			} else if len(tr.CancellationReasons) != tr.TxItemsLen {
				errs = append(errs, fmt.Errorf("I-4 transfer[%d]: len(CancellationReasons)=%d != len(TransactItems)=%d (%v)",
					idx, len(tr.CancellationReasons), tr.TxItemsLen, tr.CancellationReasons))
			}
			if len(tr.CancellationReasons) > 0 {
				if tr.InsufficientBalance != nil {
					wantFail := *tr.InsufficientBalance
					isFail := tr.CancellationReasons[0] == "ConditionalCheckFailed"
					if wantFail != isFail {
						errs = append(errs, fmt.Errorf("I-4 transfer[%d]: insufficientBalance=%v but CancellationReasons[0]=%q (reasons=%v)",
							idx, wantFail, tr.CancellationReasons[0], tr.CancellationReasons))
					}
				} else if tr.CancellationReasons[0] != "ConditionalCheckFailed" {
					errs = append(errs, fmt.Errorf("I-4 transfer[%d]: expected CancellationReasons[0]==\"ConditionalCheckFailed\", got %q (reasons=%v)",
						idx, tr.CancellationReasons[0], tr.CancellationReasons))
				}
				for j := 1; j < len(tr.CancellationReasons); j++ {
					if tr.InsufficientBalance == nil || *tr.InsufficientBalance {
						if tr.CancellationReasons[j] != "None" {
							errs = append(errs, fmt.Errorf("I-4 transfer[%d]: expected CancellationReasons[%d]==\"None\", got %q (reasons=%v)",
								idx, j, tr.CancellationReasons[j], tr.CancellationReasons))
						}
					} else if tr.CancellationReasons[j] == "ConditionalCheckFailed" {
						errs = append(errs, fmt.Errorf("I-4 transfer[%d]: unexpected ConditionalCheckFailed at index %d (reasons=%v)",
							idx, j, tr.CancellationReasons))
					}
				}
			}
		} else if tr.InsufficientBalance != nil && *tr.InsufficientBalance && tr.Committed {
			errs = append(errs, fmt.Errorf("I-4 transfer[%d]: transfer with insufficientBalance=true committed", idx))
		}
	}

	// I-3 CAS uniqueness & strict +1 version monotonicity.
	type verKey struct {
		acct string
		ver  int64
	}
	type etagKey struct {
		acct string
		etag string
	}
	casVerWinners := make(map[verKey]int)
	casETagWinners := make(map[etagKey]int)
	for idx, c := range h.casOps {
		if c.Committed && c.Conflict {
			errs = append(errs, fmt.Errorf("I-3 cas[%d]: cannot be both committed and conflict", idx))
		}
		if c.Committed {
			if c.TargetVersion > 0 {
				k := verKey{acct: c.Account, ver: c.TargetVersion}
				if prevIdx, exists := casVerWinners[k]; exists {
					errs = append(errs, fmt.Errorf("I-3 cas[%d] & cas[%d]: multiple CAS winners for (%s, version=%d)",
						prevIdx, idx, c.Account, c.TargetVersion))
				} else {
					casVerWinners[k] = idx
				}
				if c.NextVersion > 0 && c.NextVersion != c.TargetVersion+1 {
					errs = append(errs, fmt.Errorf("I-3 cas[%d]: version jump %d -> %d (want +1)",
						idx, c.TargetVersion, c.NextVersion))
				}
			}
			if c.TargetETag != "" {
				ek := etagKey{acct: c.Account, etag: c.TargetETag}
				if prevIdx, exists := casETagWinners[ek]; exists {
					errs = append(errs, fmt.Errorf("I-3 cas[%d] & cas[%d]: multiple CAS winners for (%s, etag=%s)",
						prevIdx, idx, c.Account, c.TargetETag))
				} else {
					casETagWinners[ek] = idx
				}
			}
			expectedVersions[c.Account]++
		}
	}

	// Final state check: I-1, I-2, I-3, and exact accounting against committed mutations.
	if !h.hasFinal {
		errs = append(errs, errors.New("I-1: final database state was not recorded"))
	} else {
		if len(h.finalBalances) != len(h.accounts) {
			errs = append(errs, fmt.Errorf("I-1 final state: expected %d accounts, got %d",
				len(h.accounts), len(h.finalBalances)))
		}
		var finalSum int64
		for _, acct := range h.accounts {
			bal, ok := h.finalBalances[acct]
			if !ok {
				errs = append(errs, fmt.Errorf("I-1 final state: missing account %s", acct))
				continue
			}
			if bal < 0 {
				errs = append(errs, fmt.Errorf("I-2 final state: account %s has negative balance %d", acct, bal))
			}
			finalSum += bal
			if bal != expectedBalances[acct] {
				errs = append(errs, fmt.Errorf("I-1 final state: account %s balance=%d, expected %d from committed transfers (lost/half-applied update)",
					acct, bal, expectedBalances[acct]))
			}
			if ver, okV := h.finalVersions[acct]; !okV {
				errs = append(errs, fmt.Errorf("I-3 final state: missing version for account %s", acct))
			} else if ver != expectedVersions[acct] {
				errs = append(errs, fmt.Errorf("I-3 final state: account %s version=%d, expected %d (1 + %d committed writes)",
					acct, ver, expectedVersions[acct], expectedVersions[acct]-1))
			}
		}
		if finalSum != h.expectedTotal {
			errs = append(errs, fmt.Errorf("I-1 final state: total mass=%d, want %d", finalSum, h.expectedTotal))
		}
	}

	return errors.Join(errs...)
}

// DeliveryEvent records receipt of a message by a consumer.
type DeliveryEvent struct {
	Group           string
	Seq             int
	MessageID       string
	DeliveryAttempt int
	At              time.Time
}

// CommitEvent records completion of message processing/acknowledgement.
type CommitEvent struct {
	Group          string
	Seq            int
	MessageID      string
	AckStartedAt   time.Time
	AckCompletedAt time.Time
}

// DLQEvent records arrival of a poison message in the Dead Letter Queue.
type DLQEvent struct {
	MessageID string
	At        time.Time
}

// LeaseMetricSample records a /metrics gcp_bridge_active_leases gauge sample.
type LeaseMetricSample struct {
	Bridge       string
	ActiveLeases float64
	SinceDrain   time.Duration
}

type msgKey struct {
	group string
	seq   int
}

// MessagingHistory records messaging chaos runs and verifies M-1..M-3.
type MessagingHistory struct {
	mu                sync.Mutex
	groups            []string
	groupSet          map[string]struct{}
	msgsPerGroup      int
	expectedPoison    map[string]struct{}
	maxDrainWindow    time.Duration
	publishedNormal   map[msgKey]string
	publishedPoison   map[string]struct{}
	deliveries        []DeliveryEvent
	commits           map[msgKey]CommitEvent
	duplicateCommits  []CommitEvent
	committedPoisons  []CommitEvent
	dlqCounts         map[string]int
	unexpectedDLQIDs  []string
	leaseSamples      []LeaseMetricSample
	renewalFaultCheck *RenewalFaultResult
}

// RenewalFaultResult captures Nemesis-4 heartbeat fault expectations.
type RenewalFaultResult struct {
	Streak2Survived bool
	Streak3Evicted  bool
}

// NewMessagingHistory creates a history verifier for M-1..M-3.
func NewMessagingHistory(groups []string, msgsPerGroup int, poisonIDs []string) *MessagingHistory {
	gCopy := append([]string(nil), groups...)
	sort.Strings(gCopy)
	gSet := make(map[string]struct{}, len(gCopy))
	for _, g := range gCopy {
		gSet[g] = struct{}{}
	}
	pSet := make(map[string]struct{}, len(poisonIDs))
	for _, id := range poisonIDs {
		pSet[id] = struct{}{}
	}
	return &MessagingHistory{
		groups:          gCopy,
		groupSet:        gSet,
		msgsPerGroup:    msgsPerGroup,
		expectedPoison:  pSet,
		maxDrainWindow:  DefaultMaxLeaseDrainDelay,
		publishedNormal: make(map[msgKey]string, len(gCopy)*msgsPerGroup),
		publishedPoison: make(map[string]struct{}, len(poisonIDs)),
		commits:         make(map[msgKey]CommitEvent, len(gCopy)*msgsPerGroup),
		dlqCounts:       make(map[string]int, len(poisonIDs)),
	}
}

// SetMaxDrainWindow overrides the M-3 active lease zero drain deadline (default 3s).
func (m *MessagingHistory) SetMaxDrainWindow(d time.Duration) {
	m.mu.Lock()
	m.maxDrainWindow = d
	m.mu.Unlock()
}

// RecordPublished records a published normal or poison message.
func (m *MessagingHistory) RecordPublished(group string, seq int, msgID string, poison bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if poison {
		m.publishedPoison[msgID] = struct{}{}
		return
	}
	m.publishedNormal[msgKey{group: group, seq: seq}] = msgID
}

// RecordDelivered records delivery of a normal message to a consumer.
func (m *MessagingHistory) RecordDelivered(group string, seq int, msgID string, deliveryAttempt int, at time.Time) {
	m.mu.Lock()
	m.deliveries = append(m.deliveries, DeliveryEvent{
		Group:           group,
		Seq:             seq,
		MessageID:       msgID,
		DeliveryAttempt: deliveryAttempt,
		At:              at,
	})
	m.mu.Unlock()
}

// RecordCommitted records idempotent consumer commit of a normal message.
// ackStartedAt is the timestamp when DeleteMessage/Complete began on the client;
// ackCompletedAt is when 200 OK returned.
func (m *MessagingHistory) RecordCommitted(group string, seq int, msgID string, ackStartedAt, ackCompletedAt time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ev := CommitEvent{
		Group:          group,
		Seq:            seq,
		MessageID:      msgID,
		AckStartedAt:   ackStartedAt,
		AckCompletedAt: ackCompletedAt,
	}
	if _, isPoison := m.expectedPoison[msgID]; isPoison {
		m.committedPoisons = append(m.committedPoisons, ev)
		return
	}
	k := msgKey{group: group, seq: seq}
	if _, exists := m.commits[k]; exists {
		m.duplicateCommits = append(m.duplicateCommits, ev)
		return
	}
	m.commits[k] = ev
}

// RecordDLQ records consumption of a message from the Dead Letter Queue.
func (m *MessagingHistory) RecordDLQ(msgID string, at time.Time) {
	_ = at
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, expected := m.expectedPoison[msgID]; !expected {
		m.unexpectedDLQIDs = append(m.unexpectedDLQIDs, msgID)
	}
	m.dlqCounts[msgID]++
}

// RecordLeaseMetric records a scraped gcp_bridge_active_leases gauge sample.
func (m *MessagingHistory) RecordLeaseMetric(bridge string, activeLeases float64, sinceDrain time.Duration) {
	m.mu.Lock()
	m.leaseSamples = append(m.leaseSamples, LeaseMetricSample{
		Bridge:       bridge,
		ActiveLeases: activeLeases,
		SinceDrain:   sinceDrain,
	})
	m.mu.Unlock()
}

// RecordRenewalFaultResult records Nemesis-4 streak=2 survival vs streak=3 eviction observations.
func (m *MessagingHistory) RecordRenewalFaultResult(res RenewalFaultResult) {
	m.mu.Lock()
	cp := res
	m.renewalFaultCheck = &cp
	m.mu.Unlock()
}

// CommittedCount returns how many unique expected (group, seq) pairs are committed.
func (m *MessagingHistory) CommittedCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	count := 0
	for _, g := range m.groups {
		for s := 1; s <= m.msgsPerGroup; s++ {
			if _, ok := m.commits[msgKey{group: g, seq: s}]; ok {
				count++
			}
		}
	}
	return count
}

// DLQUniqueCount returns how many expected poison messages have been seen in DLQ >= 1 time.
func (m *MessagingHistory) DLQUniqueCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	count := 0
	for id := range m.expectedPoison {
		if m.dlqCounts[id] > 0 {
			count++
		}
	}
	return count
}

// Verify checks invariants M-1, M-2, and M-3 (plus optional Nemesis-4 check).
func (m *MessagingHistory) Verify() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	var errs []error

	// M-1: Zero Silent Message Loss — 100% normal committed & 100% poison in DLQ exactly once.
	for _, g := range m.groups {
		for s := 1; s <= m.msgsPerGroup; s++ {
			if _, ok := m.commits[msgKey{group: g, seq: s}]; !ok {
				errs = append(errs, fmt.Errorf("M-1: missing committed normal message (%s, seq=%d)", g, s))
			}
		}
	}
	for _, cp := range m.committedPoisons {
		errs = append(errs, fmt.Errorf("M-1: poison message %q was committed normally instead of routed to DLQ", cp.MessageID))
	}
	var poisonIDs []string
	for id := range m.expectedPoison {
		poisonIDs = append(poisonIDs, id)
	}
	sort.Strings(poisonIDs)
	for _, id := range poisonIDs {
		cnt := m.dlqCounts[id]
		if cnt == 0 {
			errs = append(errs, fmt.Errorf("M-1: poison message %q missing from DLQ", id))
		} else if cnt > 1 {
			errs = append(errs, fmt.Errorf("M-1: poison message %q appeared in DLQ %d times (expected 1)", id, cnt))
		}
	}
	for _, id := range m.unexpectedDLQIDs {
		errs = append(errs, fmt.Errorf("M-1: unexpected non-poison message %q routed to DLQ", id))
	}

	// M-2: Per-Group / Per-Session FIFO Ordering Across Crashes.
	// 1. In chronological delivery order, seq per group must never regress (catches late out-of-order redeliveries).
	// 2. For every delivery of (g, s) with s > 1, (g, s-1) MUST already have been
	//    committed (ack started at or before this delivery timestamp).
	orderedDeliveries := append([]DeliveryEvent(nil), m.deliveries...)
	sort.SliceStable(orderedDeliveries, func(i, j int) bool {
		return orderedDeliveries[i].At.Before(orderedDeliveries[j].At)
	})
	maxSeqByGroup := make(map[string]int, len(m.groups))
	for i, d := range orderedDeliveries {
		if _, known := m.groupSet[d.Group]; !known {
			errs = append(errs, fmt.Errorf("M-2 delivery[%d]: unknown group %q", i, d.Group))
			continue
		}
		if prevMax, seen := maxSeqByGroup[d.Group]; seen && d.Seq < prevMax {
			errs = append(errs, fmt.Errorf("M-2 delivery[%d]: out-of-order late delivery (%s, seq=%d) at %s after seq=%d already delivered",
				i, d.Group, d.Seq, d.At.Format(time.RFC3339Nano), prevMax))
		}
		if d.Seq > maxSeqByGroup[d.Group] {
			maxSeqByGroup[d.Group] = d.Seq
		}
		if d.Seq <= 1 {
			continue
		}
		prevKey := msgKey{group: d.Group, seq: d.Seq - 1}
		prevCommit, ok := m.commits[prevKey]
		if !ok {
			errs = append(errs, fmt.Errorf("M-2 delivery[%d]: (%s, seq=%d) delivered at %s while (%s, seq=%d) was never committed",
				i, d.Group, d.Seq, d.At.Format(time.RFC3339Nano), d.Group, d.Seq-1))
			continue
		}
		if prevCommit.AckStartedAt.After(d.At) {
			errs = append(errs, fmt.Errorf("M-2 delivery[%d]: (%s, seq=%d) delivered at %s before (%s, seq=%d) ack began at %s",
				i, d.Group, d.Seq, d.At.Format(time.RFC3339Nano), d.Group, d.Seq-1, prevCommit.AckStartedAt.Format(time.RFC3339Nano)))
		}
	}

	// M-3: Zero Zombie Leases — gcp_bridge_active_leases == 0 within MaxDrainWindow (3s)
	// and must remain 0 for all subsequent samples without spiking past drain/window.
	if len(m.leaseSamples) == 0 {
		errs = append(errs, errors.New("M-3: no gcp_bridge_active_leases metric samples recorded"))
	} else {
		byBridge := make(map[string][]LeaseMetricSample)
		for _, s := range m.leaseSamples {
			byBridge[s.Bridge] = append(byBridge[s.Bridge], s)
		}
		var bridges []string
		for b := range byBridge {
			bridges = append(bridges, b)
		}
		sort.Strings(bridges)
		for _, b := range bridges {
			samples := byBridge[b]
			sort.SliceStable(samples, func(i, j int) bool {
				return samples[i].SinceDrain < samples[j].SinceDrain
			})
			firstZeroIdx := -1
			for idx, s := range samples {
				if s.ActiveLeases == 0 && s.SinceDrain <= m.maxDrainWindow {
					firstZeroIdx = idx
					break
				}
			}
			last := samples[len(samples)-1]
			if firstZeroIdx < 0 {
				errs = append(errs, fmt.Errorf("M-3 (%s): gcp_bridge_active_leases did not reach 0 within %s (last=%v at %s)",
					b, m.maxDrainWindow, last.ActiveLeases, last.SinceDrain))
				continue
			}
			for idx := firstZeroIdx + 1; idx < len(samples); idx++ {
				if samples[idx].ActiveLeases != 0 {
					errs = append(errs, fmt.Errorf("M-3 (%s): gcp_bridge_active_leases spiked back to %v at %s after draining to 0 at %s",
						b, samples[idx].ActiveLeases, samples[idx].SinceDrain, samples[firstZeroIdx].SinceDrain))
					break
				}
			}
			for _, s := range samples {
				if s.SinceDrain > m.maxDrainWindow && s.ActiveLeases != 0 {
					errs = append(errs, fmt.Errorf("M-3 (%s): gcp_bridge_active_leases=%v past maxDrainWindow=%s (at %s)",
						b, s.ActiveLeases, m.maxDrainWindow, s.SinceDrain))
					break
				}
			}
			if last.ActiveLeases != 0 {
				errs = append(errs, fmt.Errorf("M-3 (%s): final gcp_bridge_active_leases=%v (want 0)", b, last.ActiveLeases))
			}
		}
	}

	if m.renewalFaultCheck != nil {
		if !m.renewalFaultCheck.Streak2Survived {
			errs = append(errs, errors.New("Nemesis-4: streak=2 ModifyAckDeadline errors did not survive as expected"))
		}
		if !m.renewalFaultCheck.Streak3Evicted {
			errs = append(errs, errors.New("Nemesis-4: streak=3 ModifyAckDeadline errors did not trigger StopReasonRenewalFailed eviction"))
		}
	}

	return errors.Join(errs...)
}

// ParsePrometheusGauge extracts the float64 value for metricName matching labels (substring or exact label pairs)
// from Prometheus text exposition format.
func ParsePrometheusGauge(metricsText, metricName, bridgeLabel string) (float64, bool) {
	lines := strings.Split(metricsText, "\n")
	for _, ln := range lines {
		ln = strings.TrimSpace(ln)
		if ln == "" || strings.HasPrefix(ln, "#") {
			continue
		}
		if !strings.HasPrefix(ln, metricName) {
			continue
		}
		if bridgeLabel != "" && !strings.Contains(ln, fmt.Sprintf(`bridge=%q`, bridgeLabel)) {
			continue
		}
		fields := strings.Fields(ln)
		if len(fields) < 2 {
			continue
		}
		var val float64
		if _, err := fmt.Sscanf(fields[len(fields)-1], "%f", &val); err == nil {
			return val, true
		}
	}
	return 0, false
}

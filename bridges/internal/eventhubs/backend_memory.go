package eventhubs

import (
	"context"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type memPartition struct {
	mu         sync.Mutex
	id         string
	lastMs     int64
	low19      uint32
	beginSeq   int64
	lastSeq    int64
	lastOffset string
	lastEnq    time.Time
	events     []EventData
}

func (p *memPartition) nextSeqLocked(now time.Time) (int64, string, time.Time) {
	ms := now.UTC().UnixMilli()
	if ms < EpochTimestampOffsetMs {
		ms = EpochTimestampOffsetMs
	}
	if ms < p.lastMs {
		ms = p.lastMs
	}
	if ms == p.lastMs {
		p.low19++
		if p.low19 >= (1 << 19) {
			p.lastMs++
			p.low19 = 0
		}
	} else {
		p.lastMs = ms
		p.low19 = 0
	}
	seq := ((p.lastMs - EpochTimestampOffsetMs) << 19) | int64(p.low19)
	if seq <= p.lastSeq {
		seq = p.lastSeq + 1
	}
	offset := FormatOffset(seq)
	enq := time.UnixMilli(p.lastMs).UTC()
	if p.beginSeq == 0 && len(p.events) == 0 {
		p.beginSeq = seq
	}
	p.lastSeq = seq
	p.lastOffset = offset
	p.lastEnq = enq
	return seq, offset, enq
}

type memHub struct {
	meta       EventHubMeta
	cgs        map[string]string // lower(cg) -> canonical cg
	partitions []*memPartition
	rr         atomic.Uint64
}

func cloneEventHubMeta(m EventHubMeta) EventHubMeta {
	m.PartitionIDs = slices.Clone(m.PartitionIDs)
	m.ConsumerGroups = slices.Clone(m.ConsumerGroups)
	return m
}

type memReceiver struct {
	linkID      string
	hub         string
	cg          string
	partitionID string
	sel         Selector
	cursor      int
	lastSeq     int64
}

// MemoryDriver implements EventHubsBackend purely in-memory with strict per-partition ordering and mutex safety.
type MemoryDriver struct {
	cfg     Config
	metrics *EventHubsMetrics
	clock   func() time.Time

	mu        sync.RWMutex
	hubs      map[string]*memHub
	receivers map[string]*memReceiver
	cgCursors map[string]int // lower(hub)\x00lower(cg)\x00partID -> cursor
}

var _ EventHubsBackend = (*MemoryDriver)(nil)

// NewMemoryDriver initializes an in-memory EventHubsBackend with seeded topology.
func NewMemoryDriver(cfg Config, metrics *EventHubsMetrics) *MemoryDriver {
	d := &MemoryDriver{
		cfg:       cfg,
		metrics:   metrics,
		clock:     time.Now,
		hubs:      make(map[string]*memHub),
		receivers: make(map[string]*memReceiver),
		cgCursors: make(map[string]int),
	}
	ctx := context.Background()
	for _, seed := range cfg.SeedHubs {
		_, _ = d.EnsureHub(ctx, seed)
	}
	return d
}

func (d *MemoryDriver) BackendName() string { return "pubsub" }

// SetClock overrides the clock used by MemoryDriver (primarily for deterministic tests).
func (d *MemoryDriver) SetClock(fn func() time.Time) {
	if fn != nil {
		d.clock = fn
	}
}

func (d *MemoryDriver) HealthCheck(context.Context) error { return nil }

func (d *MemoryDriver) Close() error { return nil }

func (d *MemoryDriver) EnsureHub(_ context.Context, seed EventHubSeed) (EventHubMeta, error) {
	name := strings.TrimSpace(seed.Name)
	key := strings.ToLower(name)
	pCount := seed.PartitionCount
	if pCount <= 0 {
		pCount = DefaultPartitionCount
	}
	if pCount > MaxPartitionCount {
		pCount = MaxPartitionCount
	}
	retDays := seed.RetentionDays
	if retDays <= 0 {
		retDays = DefaultRetentionDays
	}
	if retDays > MaxRetentionDays {
		retDays = MaxRetentionDays
	}
	cgs := appendUniqueString(nil, DefaultConsumerGroup)
	for _, cg := range seed.ConsumerGroups {
		cgs = appendUniqueString(cgs, cg)
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	if existing, ok := d.hubs[key]; ok {
		for _, cg := range cgs {
			lk := strings.ToLower(cg)
			if _, exists := existing.cgs[lk]; !exists {
				existing.cgs[lk] = cg
				existing.meta.ConsumerGroups = append(existing.meta.ConsumerGroups, cg)
			}
		}
		return cloneEventHubMeta(existing.meta), nil
	}

	const maxMemPartitions = 1024
	if pCount <= 0 {
		pCount = 1
	} else if pCount > maxMemPartitions {
		pCount = maxMemPartitions
	}
	partIDs := make([]string, pCount)
	parts := make([]*memPartition, pCount)
	for i := 0; i < pCount; i++ {
		pid := strconv.Itoa(i)
		partIDs[i] = pid
		parts[i] = &memPartition{
			id:         pid,
			lastOffset: "-1",
			lastSeq:    -1,
			beginSeq:   0,
		}
	}
	cgMap := make(map[string]string, len(cgs))
	for _, cg := range cgs {
		cgMap[strings.ToLower(cg)] = cg
	}
	meta := EventHubMeta{
		Name:              name,
		PubSubTopic:       TopicShortName(name),
		PartitionCount:    pCount,
		PartitionIDs:      partIDs,
		RetentionDuration: time.Duration(retDays) * 24 * time.Hour,
		ConsumerGroups:    cgs,
		CreatedAt:         d.clock().UTC(),
	}
	d.hubs[key] = &memHub{
		meta:       meta,
		cgs:        cgMap,
		partitions: parts,
	}
	return cloneEventHubMeta(meta), nil
}

func (d *MemoryDriver) getHub(name string) (*memHub, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	h, ok := d.hubs[strings.ToLower(strings.TrimSpace(name))]
	return h, ok
}

func (d *MemoryDriver) GetHub(_ context.Context, name string) (EventHubMeta, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	h, ok := d.hubs[strings.ToLower(strings.TrimSpace(name))]
	if !ok {
		return EventHubMeta{}, false
	}
	return cloneEventHubMeta(h.meta), true
}

func (d *MemoryDriver) HubExists(_ context.Context, name string) bool {
	_, ok := d.getHub(name)
	return ok
}

func (d *MemoryDriver) ListHubs(_ context.Context) []EventHubMeta {
	d.mu.RLock()
	defer d.mu.RUnlock()
	out := make([]EventHubMeta, 0, len(d.hubs))
	for _, h := range d.hubs {
		out = append(out, cloneEventHubMeta(h.meta))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (d *MemoryDriver) DeleteHub(_ context.Context, name string) error {
	key := strings.ToLower(strings.TrimSpace(name))
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.hubs[key]; !ok {
		return hubNotFoundErr(name)
	}
	delete(d.hubs, key)
	return nil
}

func (d *MemoryDriver) EnsureConsumerGroup(_ context.Context, hub, cg string) error {
	cg = strings.TrimSpace(cg)
	if cg == "" {
		cg = DefaultConsumerGroup
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	h, ok := d.hubs[strings.ToLower(strings.TrimSpace(hub))]
	if !ok {
		return hubNotFoundErr(hub)
	}
	lk := strings.ToLower(cg)
	if _, exists := h.cgs[lk]; !exists {
		h.cgs[lk] = cg
		h.meta.ConsumerGroups = append(h.meta.ConsumerGroups, cg)
	}
	return nil
}

func (d *MemoryDriver) ConsumerGroupExists(_ context.Context, hub, cg string) bool {
	if strings.TrimSpace(cg) == "" {
		cg = DefaultConsumerGroup
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	h, ok := d.hubs[strings.ToLower(strings.TrimSpace(hub))]
	if !ok {
		return false
	}
	_, exists := h.cgs[strings.ToLower(strings.TrimSpace(cg))]
	return exists
}

func (d *MemoryDriver) DeleteConsumerGroup(_ context.Context, hub, cg string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	h, ok := d.hubs[strings.ToLower(strings.TrimSpace(hub))]
	if !ok {
		return hubNotFoundErr(hub)
	}
	lk := strings.ToLower(strings.TrimSpace(cg))
	if _, exists := h.cgs[lk]; !exists {
		return consumerGroupNotFoundErr(hub, cg)
	}
	delete(h.cgs, lk)
	filtered := make([]string, 0, len(h.meta.ConsumerGroups))
	for _, item := range h.meta.ConsumerGroups {
		if !strings.EqualFold(item, cg) {
			filtered = append(filtered, item)
		}
	}
	h.meta.ConsumerGroups = filtered
	return nil
}

func (d *MemoryDriver) GetPartitionRuntimeInfo(_ context.Context, hub, partitionID string) (PartitionRuntimeInfo, error) {
	h, ok := d.getHub(hub)
	if !ok {
		return PartitionRuntimeInfo{}, hubNotFoundErr(hub)
	}
	pIdx, err := ValidatePartitionID(partitionID, len(h.partitions))
	if err != nil {
		return PartitionRuntimeInfo{}, err
	}
	p := h.partitions[pIdx]
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.events) == 0 {
		return PartitionRuntimeInfo{
			Name:                       h.meta.Name,
			PartitionID:                p.id,
			BeginSequenceNumber:        -1,
			LastEnqueuedSequenceNumber: -1,
			LastEnqueuedOffset:         "-1",
			LastEnqueuedTimeUTC:        h.meta.CreatedAt,
			IsEmpty:                    true,
		}, nil
	}
	return PartitionRuntimeInfo{
		Name:                       h.meta.Name,
		PartitionID:                p.id,
		BeginSequenceNumber:        p.beginSeq,
		LastEnqueuedSequenceNumber: p.lastSeq,
		LastEnqueuedOffset:         p.lastOffset,
		LastEnqueuedTimeUTC:        p.lastEnq,
		IsEmpty:                    false,
	}, nil
}

type assignedEvent struct {
	partIdx     int
	partID      string
	orderingKey string
	ev          EventData
}

func (d *MemoryDriver) prepareEvents(h *memHub, explicitPartition string, events []EventData) ([]assignedEvent, error) {
	pCount := len(h.partitions)
	explicitIdx := -1
	if explicitPartition != "" {
		idx, err := ValidatePartitionID(explicitPartition, pCount)
		if err != nil {
			return nil, err
		}
		explicitIdx = idx
	}

	rrFallback := -1
	out := make([]assignedEvent, 0, len(events))
	for _, ev := range events {
		var pIdx int
		var ordKey string
		if explicitIdx >= 0 {
			pIdx = explicitIdx
			if ev.PartitionKey != "" {
				ordKey = ev.PartitionKey
			} else if d.cfg.StrictPartitionOrder {
				ordKey = "part-" + strconv.Itoa(pIdx)
			}
		} else if ev.PartitionKey != "" {
			pIdx = HashPartitionKey(ev.PartitionKey, pCount)
			ordKey = ev.PartitionKey
		} else {
			if rrFallback < 0 {
				rrFallback = int((h.rr.Add(1) - 1) % uint64(pCount))
			}
			pIdx = rrFallback
			ordKey = ""
		}
		evCopy := ev
		evCopy.PartitionID = strconv.Itoa(pIdx)
		out = append(out, assignedEvent{
			partIdx:     pIdx,
			partID:      evCopy.PartitionID,
			orderingKey: ordKey,
			ev:          evCopy,
		})
	}
	return out, nil
}

func (d *MemoryDriver) PublishBatch(_ context.Context, hub string, explicitPartition string, events []EventData) ([]int64, error) {
	h, ok := d.getHub(hub)
	if !ok {
		return nil, hubNotFoundErr(hub)
	}
	assigned, err := d.prepareEvents(h, explicitPartition, events)
	if err != nil {
		return nil, err
	}
	seqs := d.commitAssignedEvents(h, assigned)
	return seqs, nil
}

func (d *MemoryDriver) commitAssignedEvents(h *memHub, assigned []assignedEvent) []int64 {
	// Lock distinct target partitions in deterministic index order to avoid deadlocks.
	idxSet := make(map[int]struct{}, len(assigned))
	idxs := make([]int, 0, len(assigned))
	for _, ae := range assigned {
		if _, ok := idxSet[ae.partIdx]; !ok {
			idxSet[ae.partIdx] = struct{}{}
			idxs = append(idxs, ae.partIdx)
		}
	}
	sort.Ints(idxs)
	for _, idx := range idxs {
		h.partitions[idx].mu.Lock()
	}
	defer func() {
		for i := len(idxs) - 1; i >= 0; i-- {
			h.partitions[idxs[i]].mu.Unlock()
		}
	}()

	now := d.clock()
	seqs := make([]int64, len(assigned))
	for i := range assigned {
		p := h.partitions[assigned[i].partIdx]
		var seq int64
		var offset string
		var enq time.Time
		if assigned[i].ev.SequenceNumber > 0 {
			seq = assigned[i].ev.SequenceNumber
			offset = assigned[i].ev.Offset
			if offset == "" {
				offset = FormatOffset(seq)
			}
			enq = assigned[i].ev.EnqueuedTimeUTC
			if enq.IsZero() {
				enq = ExtractPublishTimeFromSeq(seq)
			}
			if p.beginSeq == 0 && len(p.events) == 0 {
				p.beginSeq = seq
			}
			if seq > p.lastSeq {
				p.lastSeq = seq
				p.lastOffset = offset
				p.lastEnq = enq
			}
		} else {
			seq, offset, enq = p.nextSeqLocked(now)
		}
		assigned[i].ev.SequenceNumber = seq
		assigned[i].ev.Offset = offset
		assigned[i].ev.EnqueuedTimeUTC = enq
		p.events = append(p.events, assigned[i].ev)
		seqs[i] = seq
		if d.metrics != nil {
			d.metrics.EventsIngested.WithLabelValues(h.meta.Name, assigned[i].partID).Inc()
		}
	}
	return seqs
}

func (d *MemoryDriver) OpenReceiver(_ context.Context, linkID, hub, cg, partitionID string, sel Selector) error {
	if strings.TrimSpace(cg) == "" {
		cg = DefaultConsumerGroup
	}
	d.mu.Lock()
	defer d.mu.Unlock()

	h, ok := d.hubs[strings.ToLower(strings.TrimSpace(hub))]
	if !ok {
		return hubNotFoundErr(hub)
	}
	if _, exists := h.cgs[strings.ToLower(strings.TrimSpace(cg))]; !exists {
		return consumerGroupNotFoundErr(hub, cg)
	}
	pIdx, err := ValidatePartitionID(partitionID, len(h.partitions))
	if err != nil {
		return err
	}
	p := h.partitions[pIdx]
	cursor := 0
	var initLastSeq int64
	if sel.Kind == SelectorLatest {
		sel.Enqueued = time.Time{}
		p.mu.Lock()
		cursor = len(p.events)
		if p.lastSeq > 0 {
			initLastSeq = p.lastSeq
		}
		p.mu.Unlock()
	} else if sel.Kind == SelectorDefault {
		ck := cgCursorKey(hub, cg, partitionID)
		cursor = d.cgCursors[ck]
	}

	d.receivers[linkID] = &memReceiver{
		linkID:      linkID,
		hub:         h.meta.Name,
		cg:          cg,
		partitionID: p.id,
		sel:         sel,
		cursor:      cursor,
		lastSeq:     initLastSeq,
	}
	if d.metrics != nil && sel.Kind != SelectorDefault {
		d.metrics.PartitionSeeks.WithLabelValues(h.meta.Name, cg, string(sel.Kind)).Inc()
	}
	return nil
}

func (d *MemoryDriver) ReceiveEvents(ctx context.Context, linkID, hub, cg, partitionID string, max int, wait time.Duration) ([]EventData, error) {
	if max <= 0 {
		max = 1
	}
	if strings.TrimSpace(cg) == "" {
		cg = DefaultConsumerGroup
	}
	deadline := d.clock().Add(wait)
	for {
		out, err := d.tryReceiveOnce(linkID, hub, cg, partitionID, max)
		if err != nil || len(out) > 0 || wait <= 0 || !d.clock().Before(deadline) {
			return out, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(15 * time.Millisecond):
		}
	}
}

func (d *MemoryDriver) tryReceiveOnce(linkID, hub, cg, partitionID string, max int) ([]EventData, error) {
	d.mu.Lock()
	h, ok := d.hubs[strings.ToLower(strings.TrimSpace(hub))]
	if !ok {
		d.mu.Unlock()
		return nil, hubNotFoundErr(hub)
	}
	pIdx, err := ValidatePartitionID(partitionID, len(h.partitions))
	if err != nil {
		d.mu.Unlock()
		return nil, err
	}
	rx := d.receivers[linkID]
	if rx == nil {
		rx = &memReceiver{
			linkID:      linkID,
			hub:         h.meta.Name,
			cg:          cg,
			partitionID: partitionID,
			sel:         Selector{Kind: SelectorDefault},
			cursor:      d.cgCursors[cgCursorKey(hub, cg, partitionID)],
		}
		d.receivers[linkID] = rx
	}
	cursor := rx.cursor
	sel := rx.sel
	d.mu.Unlock()

	p := h.partitions[pIdx]
	p.mu.Lock()
	var out []EventData
	newCursor := cursor
	for newCursor < len(p.events) && len(out) < max {
		ev := p.events[newCursor]
		newCursor++
		if sel.Matches(ev) {
			out = append(out, ev)
		}
	}
	p.mu.Unlock()

	if newCursor != cursor {
		d.mu.Lock()
		if curRx := d.receivers[linkID]; curRx != nil {
			curRx.cursor = newCursor
			if len(out) > 0 {
				curRx.lastSeq = out[len(out)-1].SequenceNumber
			}
			if curRx.sel.Kind == SelectorDefault {
				d.cgCursors[cgCursorKey(hub, cg, partitionID)] = newCursor
			}
		}
		d.mu.Unlock()
	}

	if d.metrics != nil && len(out) > 0 {
		d.metrics.EventsDelivered.WithLabelValues(h.meta.Name, cg, partitionID).Add(float64(len(out)))
	}
	return out, nil
}

func (d *MemoryDriver) syncEventEnqueuedTime(hub, partitionID string, seq int64, enq time.Time) {
	if seq <= 0 || enq.IsZero() {
		return
	}
	d.mu.RLock()
	h, ok := d.hubs[strings.ToLower(strings.TrimSpace(hub))]
	d.mu.RUnlock()
	if !ok {
		return
	}
	pIdx, err := ValidatePartitionID(partitionID, len(h.partitions))
	if err != nil {
		return
	}
	p := h.partitions[pIdx]
	p.mu.Lock()
	for i := len(p.events) - 1; i >= 0; i-- {
		if p.events[i].SequenceNumber == seq {
			p.events[i].EnqueuedTimeUTC = enq.UTC()
			break
		}
		if p.events[i].SequenceNumber < seq {
			break
		}
	}
	p.mu.Unlock()
}

func (d *MemoryDriver) advanceReceiverPastSeq(linkID string, seq int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if rx := d.receivers[linkID]; rx != nil && seq > rx.lastSeq {
		rx.lastSeq = seq
		if h, ok := d.hubs[strings.ToLower(rx.hub)]; ok {
			if pIdx, err := ValidatePartitionID(rx.partitionID, len(h.partitions)); err == nil {
				p := h.partitions[pIdx]
				p.mu.Lock()
				for rx.cursor < len(p.events) && p.events[rx.cursor].SequenceNumber <= seq {
					rx.cursor++
				}
				p.mu.Unlock()
			}
		}
	}
}

func (d *MemoryDriver) CloseReceiver(_ context.Context, linkID string) {
	d.mu.Lock()
	delete(d.receivers, linkID)
	d.mu.Unlock()
}

func cgCursorKey(hub, cg, partitionID string) string {
	return strings.ToLower(strings.TrimSpace(hub)) + "\x00" +
		strings.ToLower(strings.TrimSpace(cg)) + "\x00" +
		strings.TrimSpace(partitionID)
}

package azblob

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/url"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/gcsstore"
)

type leaseStatus string

const (
	leaseAvailable leaseStatus = "available"
	leaseLeased    leaseStatus = "leased"
	leaseExpired   leaseStatus = "expired"
	leaseBreaking  leaseStatus = "breaking"
	leaseBroken    leaseStatus = "broken"
)

type leaseEntry struct {
	ID        string
	State     leaseStatus
	ExpiresAt time.Time
	BreakAt   time.Time
	Infinite  bool
	Duration  int
}

func (l *leaseEntry) refresh(now time.Time) {
	if l == nil {
		return
	}
	if l.State == leaseBreaking && !now.Before(l.BreakAt) {
		l.State = leaseBroken
		return
	}
	if l.State == leaseLeased && !l.Infinite && !now.Before(l.ExpiresAt) {
		l.State = leaseExpired
	}
}

func (l *leaseEntry) statusHeader(now time.Time) (status, state string) {
	if l == nil {
		return "unlocked", "available"
	}
	l.refresh(now)
	switch l.State {
	case leaseLeased, leaseBreaking:
		return "locked", string(l.State)
	default:
		return "unlocked", string(l.State)
	}
}

type stagedBlock struct {
	ID          string
	StagingName string
	Size        int64
}

type pageRange struct {
	Start int64
	End   int64 // inclusive
	Data  []byte
}

type pageBlobState struct {
	Size        int64
	SeqNum      int64
	ContentType string
	Metadata    map[string]string
	Tags        map[string]string
	ETag        string
	Updated     time.Time
	Ranges      []pageRange // sorted, non-overlapping, 512-byte aligned
}

type appendChunk struct {
	Data []byte
}

type appendBlobState struct {
	CommittedBlocks int
	Length          int64
	Pending         []appendChunk
	Seq             int
}

type snapshotEntry struct {
	Timestamp string
	Object    gcsstore.ObjectMetadata
	Staging   string
}

type stateStore struct {
	mu               sync.Mutex
	clock            func() time.Time
	blockSeq         atomic.Uint64
	leases           map[string]*leaseEntry            // key: "c:" + container or "b:" + container + "/" + blob
	kinds            map[string]blobKind               // key: container + "/" + blob
	uncomm           map[string]map[string]stagedBlock // blobKey -> blockID -> stagedBlock
	comm             map[string][]stagedBlock          // blobKey -> committed block list
	pages            map[string]*pageBlobState         // blobKey -> page state
	appends          map[string]*appendBlobState       // blobKey -> append state
	appendFlushLocks map[string]*sync.Mutex            // blobKey -> flush mutex
	azMetaKeys       map[string]map[string]bool        // blobKey -> Azure-managed metadata keys
	snaps            map[string][]snapshotEntry        // blobKey -> snapshots
}

func newStateStore(clock func() time.Time) *stateStore {
	if clock == nil {
		clock = time.Now
	}
	return &stateStore{
		clock:            clock,
		leases:           make(map[string]*leaseEntry),
		kinds:            make(map[string]blobKind),
		uncomm:           make(map[string]map[string]stagedBlock),
		comm:             make(map[string][]stagedBlock),
		pages:            make(map[string]*pageBlobState),
		appends:          make(map[string]*appendBlobState),
		appendFlushLocks: make(map[string]*sync.Mutex),
		azMetaKeys:       make(map[string]map[string]bool),
		snaps:            make(map[string][]snapshotEntry),
	}
}

func (s *stateStore) nextBlockNonce() string {
	seq := s.blockSeq.Add(1)
	return fmt.Sprintf("%d-%s", seq, uuid.NewString()[:8])
}

func (s *stateStore) getAppendFlushMu(container, blob string) *sync.Mutex {
	s.mu.Lock()
	defer s.mu.Unlock()
	bk := blobStateKey(container, blob)
	m, ok := s.appendFlushLocks[bk]
	if !ok {
		m = &sync.Mutex{}
		s.appendFlushLocks[bk] = m
	}
	return m
}

func (s *stateStore) setAzMetaKeys(container, blob string, meta map[string]string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	bk := blobStateKey(container, blob)
	keys := make(map[string]bool, len(meta))
	for k := range meta {
		keys[k] = true
	}
	s.azMetaKeys[bk] = keys
}

func (s *stateStore) getAzMetaKeys(container, blob string) map[string]bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return maps.Clone(s.azMetaKeys[blobStateKey(container, blob)])
}

func containerLeaseKey(container string) string {
	return "c:" + container
}

func blobLeaseKey(container, blob string) string {
	return "b:" + container + "/" + blob
}

func blobStateKey(container, blob string) string {
	return container + "/" + blob
}

func (s *stateStore) setBlobKind(container, blob string, k blobKind) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.kinds[blobStateKey(container, blob)] = k
}

func (s *stateStore) getBlobKind(container, blob string) blobKind {
	s.mu.Lock()
	defer s.mu.Unlock()
	if k, ok := s.kinds[blobStateKey(container, blob)]; ok {
		return k
	}
	return blobKindBlock
}

func (s *stateStore) leaseHeadersLocked(key string, now time.Time) (string, string) {
	return s.leases[key].statusHeader(now)
}

func (s *stateStore) leaseHeaders(container, blob string) (string, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := containerLeaseKey(container)
	if blob != "" {
		key = blobLeaseKey(container, blob)
	}
	return s.leaseHeadersLocked(key, s.clock().UTC())
}

func (s *stateStore) checkLease(container, blob, providedID string, required bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := containerLeaseKey(container)
	if blob != "" {
		key = blobLeaseKey(container, blob)
	}
	l := s.leases[key]
	now := s.clock().UTC()
	if l == nil {
		if providedID != "" {
			return errLeaseMismatch
		}
		return nil
	}
	l.refresh(now)
	if l.State != leaseLeased && l.State != leaseBreaking {
		if providedID != "" {
			return errLeaseMismatch
		}
		return nil
	}
	if required && providedID == "" {
		return errLeaseRequired
	}
	if providedID != "" && providedID != l.ID {
		return errLeaseMismatch
	}
	if providedID == "" && required {
		return errLeaseRequired
	}
	return nil
}

type leaseOpResult struct {
	LeaseID   string
	LeaseTime int
	Status    int
}

func (s *stateStore) handleLeaseOp(key, action, proposedID, providedID string, duration, breakPeriod int) (leaseOpResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.clock().UTC()
	cur := s.leases[key]
	if cur != nil {
		cur.refresh(now)
	}

	switch action {
	case "acquire":
		if cur != nil && (cur.State == leaseLeased || cur.State == leaseBreaking) {
			if proposedID != "" && cur.ID == proposedID && cur.State == leaseLeased {
				return leaseOpResult{LeaseID: cur.ID, Status: 201}, nil
			}
			return leaseOpResult{}, errLeaseAlreadyLocked
		}
		id := proposedID
		if id == "" {
			id = uuid.NewString()
		}
		inf := duration == -1
		if !inf && (duration < 15 || duration > 60) {
			return leaseOpResult{}, errors.New("invalid lease duration")
		}
		entry := &leaseEntry{
			ID:       id,
			State:    leaseLeased,
			Infinite: inf,
			Duration: duration,
		}
		if !inf {
			entry.ExpiresAt = now.Add(time.Duration(duration) * time.Second)
		}
		s.leases[key] = entry
		return leaseOpResult{LeaseID: id, Status: 201}, nil

	case "renew":
		if cur == nil || (cur.State != leaseLeased && cur.State != leaseExpired) {
			return leaseOpResult{}, errLeaseNotPresent
		}
		if providedID == "" || providedID != cur.ID {
			return leaseOpResult{}, errLeaseMismatch
		}
		cur.State = leaseLeased
		if !cur.Infinite {
			d := cur.Duration
			if d < 15 || d > 60 {
				d = 30
			}
			cur.ExpiresAt = now.Add(time.Duration(d) * time.Second)
		}
		return leaseOpResult{LeaseID: cur.ID, Status: 200}, nil

	case "change":
		if cur == nil || cur.State != leaseLeased {
			return leaseOpResult{}, errLeaseNotPresent
		}
		if providedID == "" || providedID != cur.ID {
			return leaseOpResult{}, errLeaseMismatch
		}
		if proposedID == "" {
			return leaseOpResult{}, errors.New("missing proposed lease ID")
		}
		cur.ID = proposedID
		return leaseOpResult{LeaseID: cur.ID, Status: 200}, nil

	case "release":
		if cur == nil || (cur.State != leaseLeased && cur.State != leaseBreaking && cur.State != leaseExpired) {
			return leaseOpResult{}, errLeaseNotPresent
		}
		if providedID == "" || providedID != cur.ID {
			return leaseOpResult{}, errLeaseMismatch
		}
		delete(s.leases, key)
		return leaseOpResult{Status: 200}, nil

	case "break":
		if breakPeriod < 0 || breakPeriod > 60 {
			return leaseOpResult{}, errors.New("invalid lease break period")
		}
		if cur == nil {
			return leaseOpResult{}, errLeaseNotPresent
		}
		if cur.State == leaseBroken {
			return leaseOpResult{LeaseTime: 0, Status: 202}, nil
		}
		if cur.State == leaseAvailable || cur.State == leaseExpired {
			cur.State = leaseBroken
			cur.BreakAt = now
			return leaseOpResult{LeaseTime: 0, Status: 202}, nil
		}
		if breakPeriod <= 0 {
			cur.State = leaseBroken
			cur.BreakAt = now
			return leaseOpResult{LeaseTime: 0, Status: 202}, nil
		}
		breakUntil := now.Add(time.Duration(breakPeriod) * time.Second)
		if !cur.Infinite && cur.ExpiresAt.Before(breakUntil) {
			breakUntil = cur.ExpiresAt
		}
		if cur.State == leaseBreaking && cur.BreakAt.Before(breakUntil) {
			breakUntil = cur.BreakAt
		}
		cur.State = leaseBreaking
		cur.BreakAt = breakUntil
		rem := int(breakUntil.Sub(now).Seconds())
		if rem < 0 {
			rem = 0
		}
		return leaseOpResult{LeaseTime: rem, Status: 202}, nil

	default:
		return leaseOpResult{}, fmt.Errorf("unsupported lease action %q", action)
	}
}

func (s *stateStore) stageUncommittedBlock(container, blob, blockID, stagingName string, size int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	bk := blobStateKey(container, blob)
	m := s.uncomm[bk]
	if m == nil {
		m = make(map[string]stagedBlock)
		s.uncomm[bk] = m
	}
	m[blockID] = stagedBlock{ID: blockID, StagingName: stagingName, Size: size}
}

func (s *stateStore) getBlockLists(container, blob string) (committed, uncommitted []stagedBlock) {
	s.mu.Lock()
	defer s.mu.Unlock()
	bk := blobStateKey(container, blob)
	committed = append([]stagedBlock(nil), s.comm[bk]...)
	for _, b := range s.uncomm[bk] {
		uncommitted = append(uncommitted, b)
	}
	sort.Slice(uncommitted, func(i, j int) bool { return uncommitted[i].ID < uncommitted[j].ID })
	return committed, uncommitted
}

func (s *stateStore) resolveBlockList(container, blob string, refs []blockRef) ([]stagedBlock, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	bk := blobStateKey(container, blob)
	commMap := make(map[string]stagedBlock, len(s.comm[bk]))
	for _, b := range s.comm[bk] {
		commMap[b.ID] = b
	}
	uncommMap := s.uncomm[bk]
	resolved := make([]stagedBlock, 0, len(refs))
	for _, ref := range refs {
		if _, err := base64.StdEncoding.DecodeString(ref.ID); err != nil {
			return nil, errInvalidBlockID
		}
		switch ref.XMLName.Local {
		case "Uncommitted":
			b, ok := uncommMap[ref.ID]
			if !ok {
				return nil, fmt.Errorf("uncommitted block %q not found", ref.ID)
			}
			resolved = append(resolved, b)
		case "Committed":
			b, ok := commMap[ref.ID]
			if !ok {
				return nil, fmt.Errorf("committed block %q not found", ref.ID)
			}
			resolved = append(resolved, b)
		case "Latest":
			if b, ok := uncommMap[ref.ID]; ok {
				resolved = append(resolved, b)
			} else if b, ok := commMap[ref.ID]; ok {
				resolved = append(resolved, b)
			} else {
				return nil, fmt.Errorf("block %q not found", ref.ID)
			}
		default:
			return nil, fmt.Errorf("unknown block section %q", ref.XMLName.Local)
		}
	}
	return resolved, nil
}

func (s *stateStore) commitBlocks(container, blob string, committed []stagedBlock) {
	s.mu.Lock()
	defer s.mu.Unlock()
	bk := blobStateKey(container, blob)
	cp := make([]stagedBlock, len(committed))
	copy(cp, committed)
	s.comm[bk] = cp
	delete(s.uncomm, bk)
}

func (s *stateStore) clearBlobState(container, blob string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	bk := blobStateKey(container, blob)
	delete(s.kinds, bk)
	delete(s.uncomm, bk)
	delete(s.comm, bk)
	delete(s.pages, bk)
	delete(s.appends, bk)
	delete(s.azMetaKeys, bk)
	delete(s.leases, blobLeaseKey(container, blob))
}

func (s *stateStore) initPageBlob(container, blob string, size int64, seq int64, ct string, meta, tags map[string]string) (*pageBlobState, error) {
	if size < 0 || size%512 != 0 {
		return nil, errInvalidPageRange
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	bk := blobStateKey(container, blob)
	s.kinds[bk] = blobKindPage
	st := &pageBlobState{
		Size:        size,
		SeqNum:      seq,
		ContentType: ct,
		Metadata:    maps.Clone(meta),
		Tags:        maps.Clone(tags),
		ETag:        `"` + uuid.NewString() + `"`,
		Updated:     s.clock().UTC(),
	}
	s.pages[bk] = st
	return clonePageState(st), nil
}

func (s *stateStore) putPage(container, blob string, start, end int64, clearOp bool, data []byte) (*pageBlobState, error) {
	if start < 0 || end < start || start%512 != 0 || (end+1)%512 != 0 {
		return nil, errInvalidPageRange
	}
	expectedLen := end - start + 1
	if !clearOp && int64(len(data)) != expectedLen {
		return nil, errInvalidPageRange
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	bk := blobStateKey(container, blob)
	st, ok := s.pages[bk]
	if !ok {
		return nil, gcsstore.ErrObjectNotFound
	}
	if end >= st.Size {
		return nil, errInvalidPageRange
	}

	// Remove / split overlapping ranges with [start, end].
	var updated []pageRange
	for _, r := range st.Ranges {
		if r.End < start || r.Start > end {
			updated = append(updated, r)
			continue
		}
		if r.Start < start {
			leftLen := start - r.Start
			left := make([]byte, leftLen)
			copy(left, r.Data[:leftLen])
			updated = append(updated, pageRange{Start: r.Start, End: start - 1, Data: left})
		}
		if r.End > end {
			off := end + 1 - r.Start
			right := make([]byte, len(r.Data)-int(off))
			copy(right, r.Data[off:])
			updated = append(updated, pageRange{Start: end + 1, End: r.End, Data: right})
		}
	}
	if !clearOp {
		cp := make([]byte, len(data))
		copy(cp, data)
		updated = append(updated, pageRange{Start: start, End: end, Data: cp})
	}
	sort.Slice(updated, func(i, j int) bool { return updated[i].Start < updated[j].Start })
	// Coalesce adjacent ranges cleanly.
	var coalesced []pageRange
	for _, r := range updated {
		if len(coalesced) > 0 && coalesced[len(coalesced)-1].End+1 == r.Start {
			last := &coalesced[len(coalesced)-1]
			merged := make([]byte, len(last.Data)+len(r.Data))
			copy(merged, last.Data)
			copy(merged[len(last.Data):], r.Data)
			last.Data = merged
			last.End = r.End
			continue
		}
		coalesced = append(coalesced, r)
	}
	st.Ranges = coalesced
	st.ETag = `"` + uuid.NewString() + `"`
	st.Updated = s.clock().UTC()
	return clonePageState(st), nil
}

func (s *stateStore) getPageState(container, blob string) (*pageBlobState, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.pages[blobStateKey(container, blob)]
	if !ok {
		return nil, false
	}
	return clonePageState(st), true
}

func (st *pageBlobState) streamRange(start, length int64) io.ReadCloser {
	if length <= 0 {
		return io.NopCloser(bytes.NewReader(nil))
	}
	return io.NopCloser(&pageZeroFillReader{
		ranges: st.Ranges,
		pos:    start,
		end:    start + length,
	})
}

type pageZeroFillReader struct {
	ranges []pageRange
	pos    int64
	end    int64
}

func (r *pageZeroFillReader) Read(p []byte) (int, error) {
	if r.pos >= r.end {
		return 0, io.EOF
	}
	rem := r.end - r.pos
	if int64(len(p)) > rem {
		p = p[:rem]
	}
	clear(p)
	for _, pr := range r.ranges {
		if pr.End < r.pos {
			continue
		}
		if pr.Start >= r.pos+int64(len(p)) {
			break
		}
		overlapStart := r.pos
		if pr.Start > overlapStart {
			overlapStart = pr.Start
		}
		overlapEnd := r.pos + int64(len(p)) - 1
		if pr.End < overlapEnd {
			overlapEnd = pr.End
		}
		dstOff := overlapStart - r.pos
		srcOff := overlapStart - pr.Start
		n := overlapEnd - overlapStart + 1
		copy(p[dstOff:dstOff+n], pr.Data[srcOff:srcOff+n])
	}
	r.pos += int64(len(p))
	return len(p), nil
}

func clonePageState(st *pageBlobState) *pageBlobState {
	cp := *st
	cp.Metadata = maps.Clone(st.Metadata)
	cp.Tags = maps.Clone(st.Tags)
	cp.Ranges = make([]pageRange, len(st.Ranges))
	for i, r := range st.Ranges {
		b := make([]byte, len(r.Data))
		copy(b, r.Data)
		cp.Ranges[i] = pageRange{Start: r.Start, End: r.End, Data: b}
	}
	return &cp
}

func (s *stateStore) initAppendBlob(container, blob string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	bk := blobStateKey(container, blob)
	s.kinds[bk] = blobKindAppend
	s.appends[bk] = &appendBlobState{}
}

func (s *stateStore) queueAppendBlock(
	ctx context.Context,
	store gcsstore.Backend,
	container, blob string,
	data []byte,
	hasAppendPos bool, appendPos int64,
	hasMaxSize bool, maxSize int64,
) (offset int64, count int, meta gcsstore.ObjectMetadata, err error) {
	s.mu.Lock()
	bk := blobStateKey(container, blob)
	st, ok := s.appends[bk]
	if !ok {
		st = &appendBlobState{}
		s.appends[bk] = st
	}
	if st.Length == 0 && st.CommittedBlocks == 0 {
		if cur, herr := store.HeadObject(ctx, container, blob, ""); herr == nil {
			st.Length = cur.Size
		}
	}
	if hasAppendPos && st.Length != appendPos {
		s.mu.Unlock()
		return 0, 0, gcsstore.ObjectMetadata{}, errAppendPosMismatch
	}
	newSize := st.Length + int64(len(data))
	if hasMaxSize && newSize > maxSize {
		s.mu.Unlock()
		return 0, 0, gcsstore.ObjectMetadata{}, errAppendMaxExceeded
	}

	offset = st.Length
	st.Length = newSize
	st.CommittedBlocks++
	count = st.CommittedBlocks
	cp := make([]byte, len(data))
	copy(cp, data)
	st.Pending = append(st.Pending, appendChunk{Data: cp})
	s.mu.Unlock()

	// Coalesce pending chunks directly into GCS via ComposeTree.
	meta, err = s.flushAppendBlob(ctx, store, container, blob)
	return offset, count, meta, err
}

func (s *stateStore) flushAppendBlob(ctx context.Context, store gcsstore.Backend, container, blob string) (gcsstore.ObjectMetadata, error) {
	flushMu := s.getAppendFlushMu(container, blob)
	flushMu.Lock()
	defer flushMu.Unlock()

	s.mu.Lock()
	bk := blobStateKey(container, blob)
	st, ok := s.appends[bk]
	if !ok || len(st.Pending) == 0 {
		s.mu.Unlock()
		return store.HeadObject(ctx, container, blob, "")
	}
	chunks := st.Pending
	st.Pending = nil
	st.Seq++
	seq := st.Seq
	s.mu.Unlock()

	var combined bytes.Buffer
	for _, c := range chunks {
		combined.Write(c.Data)
	}
	cur, herr := store.HeadObject(ctx, container, blob, "")
	if herr != nil {
		return gcsstore.ObjectMetadata{}, herr
	}
	if cur.Size == 0 {
		return store.PutObject(ctx, gcsstore.PutObjectInput{
			Bucket:             container,
			Name:               blob,
			Body:               bytes.NewReader(combined.Bytes()),
			ContentType:        cur.ContentType,
			Metadata:           cur.Metadata,
			Tags:               cur.Tags,
			BypassPrecondition: true,
		})
	}
	stagingName := fmt.Sprintf("%sappend/%s-%d", gcsstore.StagingPrefix, url.PathEscape(blob), seq)
	if _, err := store.PutObject(ctx, gcsstore.PutObjectInput{
		Bucket: container,
		Name:   stagingName,
		Body:   bytes.NewReader(combined.Bytes()),
	}); err != nil {
		return gcsstore.ObjectMetadata{}, err
	}
	defer func() {
		_, _ = store.DeleteObject(ctx, gcsstore.DeleteObjectInput{
			Bucket:     container,
			Name:       stagingName,
			HardDelete: true,
		})
	}()
	return gcsstore.ComposeTree(ctx, store, gcsstore.ComposeInput{
		Bucket:      container,
		DestName:    blob,
		Sources:     []gcsstore.ComposeSource{{Bucket: container, Name: blob}, {Bucket: container, Name: stagingName}},
		ContentType: cur.ContentType,
		Metadata:    cur.Metadata,
		Tags:        cur.Tags,
	})
}

func (s *stateStore) committedBlockCount(container, blob string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if st, ok := s.appends[blobStateKey(container, blob)]; ok {
		return st.CommittedBlocks
	}
	return 0
}

func (s *stateStore) addSnapshot(container, blob string, entry snapshotEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	bk := blobStateKey(container, blob)
	s.snaps[bk] = append(s.snaps[bk], entry)
}

func (s *stateStore) getSnapshot(container, blob, ts string) (snapshotEntry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sn := range s.snaps[blobStateKey(container, blob)] {
		if sn.Timestamp == ts {
			return sn, true
		}
	}
	return snapshotEntry{}, false
}

func parseOptionalInt64Header(v string) (int64, bool, error) {
	if v == "" {
		return 0, false, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	return n, true, err
}

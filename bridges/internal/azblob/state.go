package azblob

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/gcsstore"
)

const (
	// Internal GCS object metadata keys (stripped from X-Ms-Meta-* responses and
	// preserved across SetBlobMetadata replacements).
	metaBridgeBlobType        = "x-bridge-blob-type"
	metaBridgeLease           = "x-bridge-lease"
	metaBridgeBlockID         = "x-bridge-block-id"
	metaBridgeCommittedBlocks = "x-bridge-committed-block-count"
	metaBridgeAzMetaKeys      = "x-bridge-az-meta-keys"

	maxCASAttempts = 16
)

func isInternalBridgeMetaKey(k string) bool {
	return strings.HasPrefix(strings.ToLower(k), "x-bridge-")
}

func stripInternalMeta(meta map[string]string) map[string]string {
	if len(meta) == 0 {
		return nil
	}
	out := make(map[string]string, len(meta))
	for k, v := range meta {
		if !isInternalBridgeMetaKey(k) {
			out[k] = v
		}
	}
	return out
}

func withBlobMeta(azMeta map[string]string, kind blobKind, extra ...string) map[string]string {
	out := make(map[string]string, len(azMeta)+2+len(extra)/2)
	keys := make([]string, 0, len(azMeta))
	for k, v := range azMeta {
		if isInternalBridgeMetaKey(k) {
			continue
		}
		out[k] = v
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out[metaBridgeBlobType] = string(kind)
	if len(keys) > 0 {
		if raw, err := json.Marshal(keys); err == nil {
			out[metaBridgeAzMetaKeys] = string(raw)
		}
	}
	for i := 0; i+1 < len(extra); i += 2 {
		out[extra[i]] = extra[i+1]
	}
	return out
}

func parseAzMetaKeys(meta map[string]string) map[string]bool {
	raw := meta[metaBridgeAzMetaKeys]
	if raw == "" {
		return nil
	}
	var keys []string
	if err := json.Unmarshal([]byte(raw), &keys); err != nil {
		return nil
	}
	out := make(map[string]bool, len(keys))
	for _, k := range keys {
		out[k] = true
	}
	return out
}

func blobKindFromMeta(meta map[string]string) blobKind {
	switch blobKind(meta[metaBridgeBlobType]) {
	case blobKindPage:
		return blobKindPage
	case blobKindAppend:
		return blobKindAppend
	case blobKindBlock:
		return blobKindBlock
	default:
		return blobKindBlock
	}
}

func committedBlockCountFromMeta(meta map[string]string) int {
	if raw := meta[metaBridgeCommittedBlocks]; raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 0 {
			return n
		}
	}
	return 0
}

func containerLeaseObjName(container string) string {
	return gcsstore.StagingPrefix + "leases/c/" + url.PathEscape(container)
}

func blobLeaseObjName(container, blob string) string {
	return gcsstore.StagingPrefix + "leases/b/" + url.PathEscape(blob)
}

func leaseObjName(container, blob string) string {
	if blob != "" {
		return blobLeaseObjName(container, blob)
	}
	return containerLeaseObjName(container)
}

func uncommittedBlockPrefix(blob string) string {
	return gcsstore.StagingPrefix + "blocks/" + url.PathEscape(blob) + "/u/"
}

func uncommittedBlockObjName(blob, blockID string) string {
	safeID := base64.RawURLEncoding.EncodeToString([]byte(blockID))
	return uncommittedBlockPrefix(blob) + safeID
}

func committedBlockPrefix(blob string) string {
	return gcsstore.StagingPrefix + "blocks/" + url.PathEscape(blob) + "/c/"
}

func committedBlockObjName(blob, blockID string) string {
	safeID := base64.RawURLEncoding.EncodeToString([]byte(blockID))
	return committedBlockPrefix(blob) + safeID
}

func blockListManifestObjName(blob string) string {
	return gcsstore.StagingPrefix + "blocklist/" + url.PathEscape(blob)
}

func pageManifestObjName(blob string) string {
	return gcsstore.StagingPrefix + "pages/" + url.PathEscape(blob)
}

func pageChunkPrefix(blob string) string {
	return gcsstore.StagingPrefix + "pagechunks/" + url.PathEscape(blob) + "/"
}

func snapshotObjName(blob, ts string) string {
	return gcsstore.StagingPrefix + "snapshots/" + url.PathEscape(blob) + "/" + url.PathEscape(ts)
}

type leaseStatus string

const (
	leaseAvailable leaseStatus = "available"
	leaseLeased    leaseStatus = "leased"
	leaseExpired   leaseStatus = "expired"
	leaseBreaking  leaseStatus = "breaking"
	leaseBroken    leaseStatus = "broken"
)

type leaseEntry struct {
	ID        string      `json:"id"`
	State     leaseStatus `json:"state"`
	ExpiresAt time.Time   `json:"expires_at,omitempty"`
	BreakAt   time.Time   `json:"break_at,omitempty"`
	Infinite  bool        `json:"infinite,omitempty"`
	Duration  int         `json:"duration,omitempty"`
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

func parseLeaseEntry(meta map[string]string) *leaseEntry {
	raw := meta[metaBridgeLease]
	if raw == "" {
		return nil
	}
	var entry leaseEntry
	if err := json.Unmarshal([]byte(raw), &entry); err != nil {
		return nil
	}
	return &entry
}

func marshalLeaseEntry(entry *leaseEntry) (string, error) {
	raw, err := json.Marshal(entry)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

type stagedBlock struct {
	ID          string `json:"id"`
	StagingName string `json:"staging_name"`
	Size        int64  `json:"size"`
}

type pageRange struct {
	Start int64  `json:"start"`
	End   int64  `json:"end"` // inclusive
	Obj   string `json:"obj"`
	Data  []byte `json:"-"`
}

type pageBlobState struct {
	Size        int64             `json:"size"`
	SeqNum      int64             `json:"seq_num"`
	ContentType string            `json:"content_type"`
	Metadata    map[string]string `json:"metadata,omitempty"`
	Tags        map[string]string `json:"tags,omitempty"`
	ETag        string            `json:"etag"`
	Updated     time.Time         `json:"updated"`
	Ranges      []pageRange       `json:"ranges,omitempty"` // sorted, non-overlapping, 512-byte aligned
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
	appendFlushLocks map[string]*sync.Mutex // local per-process flush serialization
}

func newStateStore(clock func() time.Time) *stateStore {
	if clock == nil {
		clock = time.Now
	}
	return &stateStore{
		clock:            clock,
		appendFlushLocks: make(map[string]*sync.Mutex),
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

func containerLeaseKey(container string) string {
	return "c:" + container
}

func blobLeaseKey(container, blob string) string {
	return "b:" + container + "/" + blob
}

func blobStateKey(container, blob string) string {
	return container + "/" + blob
}

func (s *stateStore) getBlobKind(ctx context.Context, store gcsstore.Backend, container, blob string) blobKind {
	meta, err := store.HeadObject(ctx, container, blob, "")
	if err != nil {
		return blobKindBlock
	}
	return blobKindFromMeta(meta.Metadata)
}

func (s *stateStore) leaseHeaders(ctx context.Context, store gcsstore.Backend, container, blob string) (string, string) {
	now := s.clock().UTC()
	meta, err := store.HeadObject(ctx, container, leaseObjName(container, blob), "")
	if err != nil {
		return "unlocked", "available"
	}
	return parseLeaseEntry(meta.Metadata).statusHeader(now)
}

func (s *stateStore) listBlobLeaseHeaders(ctx context.Context, store gcsstore.Backend, container string) map[string][2]string {
	prefix := gcsstore.StagingPrefix + "leases/b/"
	now := s.clock().UTC()
	out := make(map[string][2]string)
	token := ""
	for {
		listed, err := store.ListObjects(ctx, gcsstore.ListObjectsInput{
			Bucket:            container,
			Prefix:            prefix,
			ContinuationToken: token,
			IncludeStaging:    true,
			MaxKeys:           1000,
		})
		if err != nil {
			break
		}
		for _, obj := range listed.Objects {
			encBlob := strings.TrimPrefix(obj.Name, prefix)
			blobName, derr := url.PathUnescape(encBlob)
			if derr != nil {
				blobName = encBlob
			}
			st, lst := parseLeaseEntry(obj.Metadata).statusHeader(now)
			out[blobName] = [2]string{st, lst}
		}
		if !listed.IsTruncated || listed.NextToken == "" {
			break
		}
		token = listed.NextToken
	}
	return out
}

func (s *stateStore) checkLease(ctx context.Context, store gcsstore.Backend, container, blob, providedID string, required bool) error {
	now := s.clock().UTC()
	meta, err := store.HeadObject(ctx, container, leaseObjName(container, blob), "")
	if err != nil {
		if errors.Is(err, gcsstore.ErrObjectNotFound) || errors.Is(err, gcsstore.ErrBucketNotFound) {
			if providedID != "" {
				return errLeaseMismatch
			}
			return nil
		}
		return err
	}
	l := parseLeaseEntry(meta.Metadata)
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

func (s *stateStore) handleLeaseOp(ctx context.Context, store gcsstore.Backend, container, blob, action, proposedID, providedID string, duration, breakPeriod int) (leaseOpResult, error) {
	objName := leaseObjName(container, blob)
	for attempt := 0; attempt < maxCASAttempts; attempt++ {
		now := s.clock().UTC()
		meta, err := store.HeadObject(ctx, container, objName, "")
		var cur *leaseEntry
		exists := false
		if err == nil {
			exists = true
			cur = parseLeaseEntry(meta.Metadata)
			if cur != nil {
				cur.refresh(now)
			}
		} else if !errors.Is(err, gcsstore.ErrObjectNotFound) {
			return leaseOpResult{}, err
		}

		var (
			next       *leaseEntry
			deleteObj  bool
			res        leaseOpResult
			opErr      error
		)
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
			next = &leaseEntry{
				ID:       id,
				State:    leaseLeased,
				Infinite: inf,
				Duration: duration,
			}
			if !inf {
				next.ExpiresAt = now.Add(time.Duration(duration) * time.Second)
			}
			res = leaseOpResult{LeaseID: id, Status: 201}

		case "renew":
			if cur == nil || (cur.State != leaseLeased && cur.State != leaseExpired) {
				return leaseOpResult{}, errLeaseNotPresent
			}
			if providedID == "" || providedID != cur.ID {
				return leaseOpResult{}, errLeaseMismatch
			}
			cp := *cur
			cp.State = leaseLeased
			if !cp.Infinite {
				d := cp.Duration
				if d < 15 || d > 60 {
					d = 30
				}
				cp.ExpiresAt = now.Add(time.Duration(d) * time.Second)
			}
			next = &cp
			res = leaseOpResult{LeaseID: cp.ID, Status: 200}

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
			cp := *cur
			cp.ID = proposedID
			next = &cp
			res = leaseOpResult{LeaseID: cp.ID, Status: 200}

		case "release":
			if cur == nil || (cur.State != leaseLeased && cur.State != leaseBreaking && cur.State != leaseExpired) {
				return leaseOpResult{}, errLeaseNotPresent
			}
			if providedID == "" || providedID != cur.ID {
				return leaseOpResult{}, errLeaseMismatch
			}
			deleteObj = true
			res = leaseOpResult{Status: 200}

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
			cp := *cur
			if cp.State == leaseAvailable || cp.State == leaseExpired || breakPeriod <= 0 {
				cp.State = leaseBroken
				cp.BreakAt = now
				next = &cp
				res = leaseOpResult{LeaseTime: 0, Status: 202}
				break
			}
			breakUntil := now.Add(time.Duration(breakPeriod) * time.Second)
			if !cp.Infinite && cp.ExpiresAt.Before(breakUntil) {
				breakUntil = cp.ExpiresAt
			}
			if cp.State == leaseBreaking && cp.BreakAt.Before(breakUntil) {
				breakUntil = cp.BreakAt
			}
			cp.State = leaseBreaking
			cp.BreakAt = breakUntil
			rem := int(breakUntil.Sub(now).Seconds())
			if rem < 0 {
				rem = 0
			}
			next = &cp
			res = leaseOpResult{LeaseTime: rem, Status: 202}

		default:
			return leaseOpResult{}, fmt.Errorf("unsupported lease action %q", action)
		}

		if deleteObj {
			_, derr := store.DeleteObject(ctx, gcsstore.DeleteObjectInput{
				Bucket:     container,
				Name:       objName,
				HardDelete: true,
			})
			if derr != nil && !errors.Is(derr, gcsstore.ErrObjectNotFound) {
				return leaseOpResult{}, derr
			}
			return res, nil
		}

		encoded, merr := marshalLeaseEntry(next)
		if merr != nil {
			return leaseOpResult{}, merr
		}
		if !exists {
			_, opErr = store.PutObject(ctx, gcsstore.PutObjectInput{
				Bucket:                container,
				Name:                  objName,
				Body:                  bytes.NewReader(nil),
				ContentType:           "application/json",
				Metadata:              map[string]string{metaBridgeLease: encoded},
				IfGenerationMatchZero: true,
			})
		} else {
			mgen := meta.Metageneration
			_, opErr = store.UpdateObject(ctx, gcsstore.UpdateObjectInput{
				Bucket:                container,
				Name:                  objName,
				ReplaceMetadata:       true,
				Metadata:              map[string]string{metaBridgeLease: encoded},
				IfMetagenerationMatch: &mgen,
			})
		}
		if opErr == nil {
			return res, nil
		}
		if errors.Is(opErr, gcsstore.ErrPreconditionFailed) {
			continue
		}
		return leaseOpResult{}, opErr
	}
	return leaseOpResult{}, errLeaseAlreadyLocked
}

func (s *stateStore) listUncommittedBlocks(ctx context.Context, store gcsstore.Backend, container, blob string) ([]stagedBlock, error) {
	prefix := uncommittedBlockPrefix(blob)
	var out []stagedBlock
	token := ""
	for {
		listed, err := store.ListObjects(ctx, gcsstore.ListObjectsInput{
			Bucket:            container,
			Prefix:            prefix,
			ContinuationToken: token,
			IncludeStaging:    true,
			MaxKeys:           1000,
		})
		if err != nil {
			return nil, err
		}
		for _, obj := range listed.Objects {
			id := obj.Metadata[metaBridgeBlockID]
			if id == "" {
				safeID := strings.TrimPrefix(obj.Name, prefix)
				if dec, derr := base64.RawURLEncoding.DecodeString(safeID); derr == nil {
					id = string(dec)
				} else {
					id = safeID
				}
			}
			out = append(out, stagedBlock{
				ID:          id,
				StagingName: obj.Name,
				Size:        obj.Size,
			})
		}
		if !listed.IsTruncated || listed.NextToken == "" {
			break
		}
		token = listed.NextToken
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func (s *stateStore) readCommittedBlockList(ctx context.Context, store gcsstore.Backend, container, blob string) ([]stagedBlock, error) {
	got, err := store.GetObject(ctx, gcsstore.GetObjectInput{
		Bucket: container,
		Name:   blockListManifestObjName(blob),
	})
	if err != nil {
		if errors.Is(err, gcsstore.ErrObjectNotFound) {
			return nil, nil
		}
		return nil, err
	}
	defer got.Body.Close()
	raw, err := io.ReadAll(got.Body)
	if err != nil {
		return nil, err
	}
	var committed []stagedBlock
	if err := json.Unmarshal(raw, &committed); err != nil {
		return nil, err
	}
	return committed, nil
}

func (s *stateStore) getBlockLists(ctx context.Context, store gcsstore.Backend, container, blob string) (committed, uncommitted []stagedBlock, err error) {
	committed, err = s.readCommittedBlockList(ctx, store, container, blob)
	if err != nil {
		return nil, nil, err
	}
	uncommitted, err = s.listUncommittedBlocks(ctx, store, container, blob)
	if err != nil {
		return nil, nil, err
	}
	return committed, uncommitted, nil
}

func (s *stateStore) resolveBlockList(ctx context.Context, store gcsstore.Backend, container, blob string, refs []blockRef) ([]stagedBlock, []stagedBlock, error) {
	committed, uncommitted, err := s.getBlockLists(ctx, store, container, blob)
	if err != nil {
		return nil, nil, err
	}
	commMap := make(map[string]stagedBlock, len(committed))
	for _, b := range committed {
		commMap[b.ID] = b
	}
	uncommMap := make(map[string]stagedBlock, len(uncommitted))
	for _, b := range uncommitted {
		uncommMap[b.ID] = b
	}
	resolved := make([]stagedBlock, 0, len(refs))
	for _, ref := range refs {
		if _, err := base64.StdEncoding.DecodeString(ref.ID); err != nil {
			return nil, nil, errInvalidBlockID
		}
		switch ref.XMLName.Local {
		case "Uncommitted":
			b, ok := uncommMap[ref.ID]
			if !ok {
				return nil, nil, fmt.Errorf("uncommitted block %q not found", ref.ID)
			}
			resolved = append(resolved, b)
		case "Committed":
			b, ok := commMap[ref.ID]
			if !ok {
				return nil, nil, fmt.Errorf("committed block %q not found", ref.ID)
			}
			resolved = append(resolved, b)
		case "Latest":
			if b, ok := uncommMap[ref.ID]; ok {
				resolved = append(resolved, b)
			} else if b, ok := commMap[ref.ID]; ok {
				resolved = append(resolved, b)
			} else {
				return nil, nil, fmt.Errorf("block %q not found", ref.ID)
			}
		default:
			return nil, nil, fmt.Errorf("unknown block section %q", ref.XMLName.Local)
		}
	}
	return resolved, uncommitted, nil
}

func (s *stateStore) commitBlocks(ctx context.Context, store gcsstore.Backend, container, blob string, resolved, previousUncommitted []stagedBlock) error {
	// Promote newly committed blocks from .../u/ to .../c/ so future PutBlockList
	// calls referencing <Committed> succeed on any replica even after uncommitted cleanup.
	uncommPrefix := uncommittedBlockPrefix(blob)
	committed := make([]stagedBlock, len(resolved))
	keptCommitted := make(map[string]struct{}, len(resolved))
	for i, blk := range resolved {
		dstName := committedBlockObjName(blob, blk.ID)
		keptCommitted[dstName] = struct{}{}
		if strings.HasPrefix(blk.StagingName, uncommPrefix) {
			if _, err := store.CopyObject(ctx, gcsstore.CopyObjectInput{
				SrcBucket: container,
				SrcName:   blk.StagingName,
				DstBucket: container,
				DstName:   dstName,
			}); err != nil {
				return err
			}
			blk.StagingName = dstName
		}
		committed[i] = blk
	}
	raw, err := json.Marshal(committed)
	if err != nil {
		return err
	}
	if _, err := store.PutObject(ctx, gcsstore.PutObjectInput{
		Bucket:             container,
		Name:               blockListManifestObjName(blob),
		Body:               bytes.NewReader(raw),
		ContentType:        "application/json",
		BypassPrecondition: true,
	}); err != nil {
		return err
	}
	// Clean up uncommitted staging objects (matching Azure semantics: uncommitted blocks are cleared on commit).
	for _, blk := range previousUncommitted {
		_, _ = store.DeleteObject(ctx, gcsstore.DeleteObjectInput{
			Bucket:     container,
			Name:       blk.StagingName,
			HardDelete: true,
		})
	}
	return nil
}

func (s *stateStore) deleteByPrefix(ctx context.Context, store gcsstore.Backend, container, prefix string) {
	token := ""
	for {
		listed, err := store.ListObjects(ctx, gcsstore.ListObjectsInput{
			Bucket:            container,
			Prefix:            prefix,
			ContinuationToken: token,
			IncludeStaging:    true,
			MaxKeys:           1000,
		})
		if err != nil {
			return
		}
		for _, obj := range listed.Objects {
			_, _ = store.DeleteObject(ctx, gcsstore.DeleteObjectInput{
				Bucket:     container,
				Name:       obj.Name,
				HardDelete: true,
			})
		}
		if !listed.IsTruncated || listed.NextToken == "" {
			break
		}
		token = listed.NextToken
	}
}

func (s *stateStore) clearBlobState(ctx context.Context, store gcsstore.Backend, container, blob string) {
	_, _ = store.DeleteObject(ctx, gcsstore.DeleteObjectInput{Bucket: container, Name: blobLeaseObjName(container, blob), HardDelete: true})
	_, _ = store.DeleteObject(ctx, gcsstore.DeleteObjectInput{Bucket: container, Name: blockListManifestObjName(blob), HardDelete: true})
	_, _ = store.DeleteObject(ctx, gcsstore.DeleteObjectInput{Bucket: container, Name: pageManifestObjName(blob), HardDelete: true})
	s.deleteByPrefix(ctx, store, container, uncommittedBlockPrefix(blob))
	s.deleteByPrefix(ctx, store, container, committedBlockPrefix(blob))
	s.deleteByPrefix(ctx, store, container, pageChunkPrefix(blob))
}

func (s *stateStore) writePageManifest(ctx context.Context, store gcsstore.Backend, container, blob string, st *pageBlobState, ifGenMatch *int64, ifGenZero bool) error {
	raw, err := json.Marshal(st)
	if err != nil {
		return err
	}
	_, err = store.PutObject(ctx, gcsstore.PutObjectInput{
		Bucket:                container,
		Name:                  pageManifestObjName(blob),
		Body:                  bytes.NewReader(raw),
		ContentType:           "application/json",
		IfGenerationMatchZero: ifGenZero,
		IfGenerationMatch:     ifGenMatch,
		BypassPrecondition:    ifGenMatch == nil && !ifGenZero,
	})
	return err
}

func (s *stateStore) readPageManifest(ctx context.Context, store gcsstore.Backend, container, blob string) (*pageBlobState, gcsstore.ObjectMetadata, bool, error) {
	got, err := store.GetObject(ctx, gcsstore.GetObjectInput{
		Bucket: container,
		Name:   pageManifestObjName(blob),
	})
	if err != nil {
		if errors.Is(err, gcsstore.ErrObjectNotFound) {
			return nil, gcsstore.ObjectMetadata{}, false, nil
		}
		return nil, gcsstore.ObjectMetadata{}, false, err
	}
	defer got.Body.Close()
	raw, err := io.ReadAll(got.Body)
	if err != nil {
		return nil, gcsstore.ObjectMetadata{}, false, err
	}
	var st pageBlobState
	if err := json.Unmarshal(raw, &st); err != nil {
		return nil, gcsstore.ObjectMetadata{}, false, err
	}
	return &st, got.Metadata, true, nil
}

func (s *stateStore) initPageBlob(ctx context.Context, store gcsstore.Backend, container, blob string, size int64, seq int64, ct string, meta, tags map[string]string) (*pageBlobState, error) {
	if size < 0 || size%512 != 0 {
		return nil, errInvalidPageRange
	}
	s.deleteByPrefix(ctx, store, container, pageChunkPrefix(blob))
	st := &pageBlobState{
		Size:        size,
		SeqNum:      seq,
		ContentType: ct,
		Metadata:    maps.Clone(stripInternalMeta(meta)),
		Tags:        maps.Clone(tags),
		ETag:        `"` + uuid.NewString() + `"`,
		Updated:     s.clock().UTC(),
	}
	if err := s.writePageManifest(ctx, store, container, blob, st, nil, false); err != nil {
		return nil, err
	}
	return clonePageState(st), nil
}

func (s *stateStore) readChunkBytes(ctx context.Context, store gcsstore.Backend, container, objName string) ([]byte, error) {
	got, err := store.GetObject(ctx, gcsstore.GetObjectInput{Bucket: container, Name: objName})
	if err != nil {
		return nil, err
	}
	defer got.Body.Close()
	return io.ReadAll(got.Body)
}

func (s *stateStore) writeChunkBytes(ctx context.Context, store gcsstore.Backend, container, blob string, start, end int64, data []byte) (string, error) {
	objName := fmt.Sprintf("%s%d-%d-%s", pageChunkPrefix(blob), start, end, s.nextBlockNonce())
	if _, err := store.PutObject(ctx, gcsstore.PutObjectInput{
		Bucket:             container,
		Name:               objName,
		Body:               bytes.NewReader(data),
		BypassPrecondition: true,
	}); err != nil {
		return "", err
	}
	return objName, nil
}

func (s *stateStore) putPage(ctx context.Context, store gcsstore.Backend, container, blob string, start, end int64, clearOp bool, data []byte) (*pageBlobState, error) {
	if start < 0 || end < start || start%512 != 0 || (end+1)%512 != 0 {
		return nil, errInvalidPageRange
	}
	expectedLen := end - start + 1
	if !clearOp && int64(len(data)) != expectedLen {
		return nil, errInvalidPageRange
	}

	var newChunkObj string
	if !clearOp {
		var werr error
		newChunkObj, werr = s.writeChunkBytes(ctx, store, container, blob, start, end, data)
		if werr != nil {
			return nil, werr
		}
	}

	for attempt := 0; attempt < maxCASAttempts; attempt++ {
		st, manMeta, ok, err := s.readPageManifest(ctx, store, container, blob)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, gcsstore.ErrObjectNotFound
		}
		if end >= st.Size {
			if newChunkObj != "" {
				_, _ = store.DeleteObject(ctx, gcsstore.DeleteObjectInput{Bucket: container, Name: newChunkObj, HardDelete: true})
			}
			return nil, errInvalidPageRange
		}

		// Remove / split overlapping ranges with [start, end].
		var updated []pageRange
		for _, r := range st.Ranges {
			if r.End < start || r.Start > end {
				updated = append(updated, r)
				continue
			}
			var existing []byte
			if r.Start < start || r.End > end {
				existing, err = s.readChunkBytes(ctx, store, container, r.Obj)
				if err != nil {
					return nil, err
				}
			}
			if r.Start < start {
				leftLen := start - r.Start
				leftObj, werr := s.writeChunkBytes(ctx, store, container, blob, r.Start, start-1, existing[:leftLen])
				if werr != nil {
					return nil, werr
				}
				updated = append(updated, pageRange{Start: r.Start, End: start - 1, Obj: leftObj})
			}
			if r.End > end {
				off := end + 1 - r.Start
				rightObj, werr := s.writeChunkBytes(ctx, store, container, blob, end+1, r.End, existing[off:])
				if werr != nil {
					return nil, werr
				}
				updated = append(updated, pageRange{Start: end + 1, End: r.End, Obj: rightObj})
			}
		}
		if !clearOp {
			updated = append(updated, pageRange{Start: start, End: end, Obj: newChunkObj})
		}
		sort.Slice(updated, func(i, j int) bool { return updated[i].Start < updated[j].Start })

		st.Ranges = updated
		st.ETag = `"` + uuid.NewString() + `"`
		st.Updated = s.clock().UTC()
		gen := manMeta.Generation
		if err := s.writePageManifest(ctx, store, container, blob, st, &gen, false); err != nil {
			if errors.Is(err, gcsstore.ErrPreconditionFailed) {
				continue
			}
			return nil, err
		}
		return clonePageState(st), nil
	}
	return nil, gcsstore.ErrPreconditionFailed
}

func (s *stateStore) getPageState(ctx context.Context, store gcsstore.Backend, container, blob string) (*pageBlobState, bool) {
	st, _, ok, err := s.readPageManifest(ctx, store, container, blob)
	if err != nil || !ok {
		return nil, false
	}
	return st, true
}

func (s *stateStore) streamPageRange(ctx context.Context, store gcsstore.Backend, container string, st *pageBlobState, start, length int64) (io.ReadCloser, error) {
	if length <= 0 {
		return io.NopCloser(bytes.NewReader(nil)), nil
	}
	endExcl := start + length
	loaded := make([]pageRange, 0, len(st.Ranges))
	for _, r := range st.Ranges {
		if r.End < start || r.Start >= endExcl {
			continue
		}
		data, err := s.readChunkBytes(ctx, store, container, r.Obj)
		if err != nil {
			return nil, err
		}
		loaded = append(loaded, pageRange{Start: r.Start, End: r.End, Data: data})
	}
	return io.NopCloser(&pageZeroFillReader{
		ranges: loaded,
		pos:    start,
		end:    endExcl,
	}), nil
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
		var b []byte
		if len(r.Data) > 0 {
			b = make([]byte, len(r.Data))
			copy(b, r.Data)
		}
		cp.Ranges[i] = pageRange{Start: r.Start, End: r.End, Obj: r.Obj, Data: b}
	}
	return &cp
}

func (s *stateStore) appendBlock(
	ctx context.Context,
	store gcsstore.Backend,
	container, blob string,
	data []byte,
	hasAppendPos bool, appendPos int64,
	hasMaxSize bool, maxSize int64,
) (offset int64, count int, meta gcsstore.ObjectMetadata, err error) {
	flushMu := s.getAppendFlushMu(container, blob)
	flushMu.Lock()
	defer flushMu.Unlock()

	cur, herr := store.HeadObject(ctx, container, blob, "")
	if herr != nil {
		return 0, 0, gcsstore.ObjectMetadata{}, herr
	}
	if blobKindFromMeta(cur.Metadata) != blobKindAppend {
		return 0, 0, gcsstore.ObjectMetadata{}, errInvalidBlobType
	}
	curLen := cur.Size
	curCount := committedBlockCountFromMeta(cur.Metadata)

	if hasAppendPos && curLen != appendPos {
		return 0, 0, gcsstore.ObjectMetadata{}, errAppendPosMismatch
	}
	newSize := curLen + int64(len(data))
	if hasMaxSize && newSize > maxSize {
		return 0, 0, gcsstore.ObjectMetadata{}, errAppendMaxExceeded
	}

	nextCount := curCount + 1
	nextMeta := maps.Clone(cur.Metadata)
	if nextMeta == nil {
		nextMeta = make(map[string]string)
	}
	nextMeta[metaBridgeBlobType] = string(blobKindAppend)
	nextMeta[metaBridgeCommittedBlocks] = strconv.Itoa(nextCount)

	if curLen == 0 {
		out, perr := store.PutObject(ctx, gcsstore.PutObjectInput{
			Bucket:             container,
			Name:               blob,
			Body:               bytes.NewReader(data),
			ContentType:        cur.ContentType,
			Metadata:           nextMeta,
			Tags:               cur.Tags,
			BypassPrecondition: true,
		})
		return 0, nextCount, out, perr
	}

	stagingName := fmt.Sprintf("%sappend/%s-%s", gcsstore.StagingPrefix, url.PathEscape(blob), s.nextBlockNonce())
	if _, err := store.PutObject(ctx, gcsstore.PutObjectInput{
		Bucket: container,
		Name:   stagingName,
		Body:   bytes.NewReader(data),
	}); err != nil {
		return 0, 0, gcsstore.ObjectMetadata{}, err
	}
	defer func() {
		_, _ = store.DeleteObject(ctx, gcsstore.DeleteObjectInput{
			Bucket:     container,
			Name:       stagingName,
			HardDelete: true,
		})
	}()
	out, cerr := gcsstore.ComposeTree(ctx, store, gcsstore.ComposeInput{
		Bucket:      container,
		DestName:    blob,
		Sources:     []gcsstore.ComposeSource{{Bucket: container, Name: blob}, {Bucket: container, Name: stagingName}},
		ContentType: cur.ContentType,
		Metadata:    nextMeta,
		Tags:        cur.Tags,
	})
	return curLen, nextCount, out, cerr
}

func (s *stateStore) committedBlockCount(ctx context.Context, store gcsstore.Backend, container, blob string) int {
	cur, err := store.HeadObject(ctx, container, blob, "")
	if err != nil {
		return 0
	}
	return committedBlockCountFromMeta(cur.Metadata)
}

func (s *stateStore) getSnapshot(ctx context.Context, store gcsstore.Backend, container, blob, ts string) (snapshotEntry, bool) {
	staging := snapshotObjName(blob, ts)
	meta, err := store.HeadObject(ctx, container, staging, "")
	if err != nil {
		return snapshotEntry{}, false
	}
	return snapshotEntry{
		Timestamp: ts,
		Object:    meta,
		Staging:   staging,
	}, true
}

func parseOptionalInt64Header(v string) (int64, bool, error) {
	if v == "" {
		return 0, false, nil
	}
	n, err := strconv.ParseInt(v, 10, 64)
	return n, true, err
}

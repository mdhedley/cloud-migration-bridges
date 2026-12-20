package gcsstore

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash/crc32"
	"hash/crc64"
	"io"
	"maps"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

const (
	StagingPrefix = "_bridge_staging/"
	streamBufSize = 64 * 1024
)

var (
	crc32cTable    = crc32.MakeTable(crc32.Castagnoli)
	crc64nvmeTable = crc64.MakeTable(protocol.CRC64NVMEPoly)
)

type storedObject struct {
	meta     ObjectMetadata
	segments [][]byte // zero-copy slice chunks so ComposeObjects doesn't copy bytes
}

func (o *storedObject) reader(start, length int64) io.ReadCloser {
	if length <= 0 || o.meta.Size == 0 {
		return io.NopCloser(bytes.NewReader(nil))
	}
	var readers []io.Reader
	var offset int64
	remaining := length
	end := start + length
	for _, seg := range o.segments {
		segLen := int64(len(seg))
		segEnd := offset + segLen
		if segEnd <= start {
			offset = segEnd
			continue
		}
		if offset >= end {
			break
		}
		localStart := int64(0)
		if start > offset {
			localStart = start - offset
		}
		take := segLen - localStart
		if take > remaining {
			take = remaining
		}
		readers = append(readers, bytes.NewReader(seg[localStart:localStart+take]))
		remaining -= take
		offset = segEnd
		if remaining <= 0 {
			break
		}
	}
	if len(readers) == 1 {
		return io.NopCloser(readers[0])
	}
	return io.NopCloser(io.MultiReader(readers...))
}

type bucketData struct {
	info    BucketInfo
	objects map[string][]*storedObject // newest first when versioned; single element when unversioned
	staging map[string]*storedObject
}

// MemoryBackend is a thread-safe in-memory GCS-compatible storage engine
// supporting generations, object lock, tags, 32-ary recursive compose, and streaming digests.
type MemoryBackend struct {
	mu      sync.RWMutex
	buckets map[string]*bucketData
	nextGen atomic.Int64
	clock   func() time.Time
}

// NewMemoryBackend creates a new in-memory storage backend.
func NewMemoryBackend() *MemoryBackend {
	m := &MemoryBackend{
		buckets: make(map[string]*bucketData),
		clock:   time.Now,
	}
	m.nextGen.Store(1000)
	return m
}

func (m *MemoryBackend) newGen() int64 {
	return m.nextGen.Add(1)
}

func (m *MemoryBackend) CreateBucket(_ context.Context, bucket string, lockEnabled bool) (BucketInfo, error) {
	if strings.TrimSpace(bucket) == "" {
		return BucketInfo{}, ErrInvalidArgument
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.buckets[bucket]; ok {
		return BucketInfo{}, ErrBucketAlreadyExists
	}
	bd := newBucketData(bucket, m.clock().UTC(), lockEnabled)
	m.buckets[bucket] = bd
	return cloneBucketInfo(bd.info), nil
}

func (m *MemoryBackend) EnsureBucket(_ context.Context, bucket string, lockEnabled bool) (BucketInfo, error) {
	if strings.TrimSpace(bucket) == "" {
		return BucketInfo{}, ErrInvalidArgument
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if bd, ok := m.buckets[bucket]; ok {
		if lockEnabled && !bd.info.ObjectLock.Enabled {
			bd.info.ObjectLock.Enabled = true
			bd.info.Versioning = "Enabled"
		}
		return cloneBucketInfo(bd.info), nil
	}
	bd := newBucketData(bucket, m.clock().UTC(), lockEnabled)
	m.buckets[bucket] = bd
	return cloneBucketInfo(bd.info), nil
}

func newBucketData(name string, now time.Time, lockEnabled bool) *bucketData {
	ver := ""
	if lockEnabled {
		ver = "Enabled"
	}
	return &bucketData{
		info: BucketInfo{
			Name:       name,
			Created:    now,
			Versioning: ver,
			ObjectLock: BucketLockConfig{Enabled: lockEnabled},
			Tags:       map[string]string{},
		},
		objects: make(map[string][]*storedObject),
		staging: make(map[string]*storedObject),
	}
}

func (m *MemoryBackend) HeadBucket(_ context.Context, bucket string) (BucketInfo, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	bd, ok := m.buckets[bucket]
	if !ok {
		return BucketInfo{}, ErrBucketNotFound
	}
	return cloneBucketInfo(bd.info), nil
}

func (m *MemoryBackend) DeleteBucket(_ context.Context, bucket string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	bd, ok := m.buckets[bucket]
	if !ok {
		return ErrBucketNotFound
	}
	for _, vers := range bd.objects {
		if len(vers) > 0 && !vers[0].meta.DeleteMarker {
			return ErrBucketNotEmpty
		}
	}
	delete(m.buckets, bucket)
	return nil
}

func (m *MemoryBackend) ListBuckets(_ context.Context) ([]BucketInfo, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]BucketInfo, 0, len(m.buckets))
	for _, bd := range m.buckets {
		out = append(out, cloneBucketInfo(bd.info))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (m *MemoryBackend) SetBucketVersioning(_ context.Context, bucket, status string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	bd, ok := m.buckets[bucket]
	if !ok {
		return ErrBucketNotFound
	}
	bd.info.Versioning = status
	return nil
}

func (m *MemoryBackend) SetBucketTags(_ context.Context, bucket string, tags map[string]string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	bd, ok := m.buckets[bucket]
	if !ok {
		return ErrBucketNotFound
	}
	bd.info.Tags = maps.Clone(tags)
	if bd.info.Tags == nil {
		bd.info.Tags = map[string]string{}
	}
	return nil
}

func (m *MemoryBackend) GetBucketTags(_ context.Context, bucket string) (map[string]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	bd, ok := m.buckets[bucket]
	if !ok {
		return nil, ErrBucketNotFound
	}
	if len(bd.info.Tags) == 0 {
		return map[string]string{}, nil
	}
	return maps.Clone(bd.info.Tags), nil
}

func (m *MemoryBackend) SetBucketObjectLock(_ context.Context, bucket string, cfg BucketLockConfig) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	bd, ok := m.buckets[bucket]
	if !ok {
		return ErrBucketNotFound
	}
	bd.info.ObjectLock = cfg
	if cfg.Enabled && bd.info.Versioning == "" {
		bd.info.Versioning = "Enabled"
	}
	return nil
}

func (m *MemoryBackend) GetBucketObjectLock(_ context.Context, bucket string) (BucketLockConfig, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	bd, ok := m.buckets[bucket]
	if !ok {
		return BucketLockConfig{}, ErrBucketNotFound
	}
	return bd.info.ObjectLock, nil
}

func (m *MemoryBackend) SetBucketLifecycle(_ context.Context, bucket string, raw []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	bd, ok := m.buckets[bucket]
	if !ok {
		return ErrBucketNotFound
	}
	bd.info.Lifecycle = bytes.Clone(raw)
	return nil
}

func (m *MemoryBackend) GetBucketLifecycle(_ context.Context, bucket string) ([]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	bd, ok := m.buckets[bucket]
	if !ok {
		return nil, ErrBucketNotFound
	}
	return bytes.Clone(bd.info.Lifecycle), nil
}

func (m *MemoryBackend) PutObject(_ context.Context, in PutObjectInput) (ObjectMetadata, error) {
	if strings.TrimSpace(in.Bucket) == "" || in.Name == "" {
		return ObjectMetadata{}, ErrInvalidArgument
	}
	segments, totalSize, sums, err := streamAndDigest(in.Body)
	if err != nil {
		return ObjectMetadata{}, err
	}
	if err := verifyExpectedChecksums(sums, in); err != nil {
		return ObjectMetadata{}, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	bd, ok := m.buckets[in.Bucket]
	if !ok {
		return ObjectMetadata{}, ErrBucketNotFound
	}

	isStaging := strings.HasPrefix(in.Name, StagingPrefix)
	if in.IfGenerationMatchZero || in.IfGenerationMatch != nil || in.IfMetagenerationMatch != nil || (!isStaging && !in.BypassPrecondition) {
		var cur *storedObject
		if isStaging {
			cur = bd.staging[in.Name]
		} else if vers := bd.objects[in.Name]; len(vers) > 0 && !vers[0].meta.DeleteMarker {
			cur = vers[0]
		}
		if in.IfGenerationMatchZero && cur != nil {
			return ObjectMetadata{}, ErrPreconditionFailed
		}
		if in.IfGenerationMatch != nil && (cur == nil || cur.meta.Generation != *in.IfGenerationMatch) {
			return ObjectMetadata{}, ErrPreconditionFailed
		}
		if in.IfMetagenerationMatch != nil && (cur == nil || cur.meta.Metageneration != *in.IfMetagenerationMatch) {
			return ObjectMetadata{}, ErrPreconditionFailed
		}
		if !isStaging && !in.BypassPrecondition {
			var metaPtr *ObjectMetadata
			if cur != nil {
				metaPtr = &cur.meta
			}
			if err := CheckPreconditions(metaPtr, in.IfMatch, in.IfUnmodifiedSince, in.IfNoneMatch, "", true); err != nil {
				return ObjectMetadata{}, err
			}
		}
	}

	gen := m.newGen()
	now := m.clock().UTC()
	etag := `"` + sums.MD5Hex + `"`
	if in.ETagOverride != "" {
		etag = ensureQuotedETag(in.ETagOverride)
	}
	verID := ""
	if !isStaging && bd.info.Versioning == "Enabled" {
		verID = strconv.FormatInt(gen, 10)
	}
	ct := in.ContentType
	if ct == "" {
		ct = "application/octet-stream"
	}
	sc := in.StorageClass
	if sc == "" {
		sc = "STANDARD"
	}
	ret := cloneRetention(in.Retention)
	if ret == nil && !isStaging && bd.info.ObjectLock.Enabled && bd.info.ObjectLock.DefaultMode != "" {
		until := now.AddDate(bd.info.ObjectLock.DefaultYears, 0, bd.info.ObjectLock.DefaultDays)
		ret = &ObjectRetention{Mode: bd.info.ObjectLock.DefaultMode, RetainUntil: until}
	}

	obj := &storedObject{
		meta: ObjectMetadata{
			Bucket:             in.Bucket,
			Name:               in.Name,
			VersionID:          verID,
			Generation:         gen,
			Metageneration:     1,
			Size:               totalSize,
			ContentType:        ct,
			ContentEncoding:    in.ContentEncoding,
			ContentDisposition: in.ContentDisposition,
			ContentLanguage:    in.ContentLanguage,
			CacheControl:       in.CacheControl,
			ETag:               etag,
			StorageClass:       sc,
			S3StorageClass:     in.S3StorageClass,
			Metadata:           cloneMap(in.Metadata),
			Tags:               cloneMap(in.Tags),
			Checksums:          sums,
			CustomTime:         in.CustomTime,
			Created:            now,
			Updated:            now,
			Retention:          ret,
			LegalHold:          in.LegalHold,
			IsLatest:           true,
		},
		segments: segments,
	}

	if isStaging {
		bd.staging[in.Name] = obj
		return cloneObjectMetadata(obj.meta), nil
	}

	if bd.info.Versioning == "Enabled" {
		prev := bd.objects[in.Name]
		for _, v := range prev {
			v.meta.IsLatest = false
		}
		bd.objects[in.Name] = append([]*storedObject{obj}, prev...)
	} else {
		bd.objects[in.Name] = []*storedObject{obj}
	}
	return cloneObjectMetadata(obj.meta), nil
}

func (m *MemoryBackend) GetObject(_ context.Context, in GetObjectInput) (*GetObjectOutput, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	bd, ok := m.buckets[in.Bucket]
	if !ok {
		return nil, ErrBucketNotFound
	}
	obj, err := findObjectLocked(bd, in.Name, in.VersionID)
	if err != nil {
		return nil, err
	}
	if err := CheckPreconditions(&obj.meta, in.IfMatch, in.IfUnmodifiedSince, in.IfNoneMatch, in.IfModifiedSince, false); err != nil {
		return nil, err
	}
	start, length, partial, err := resolveRange(obj.meta.Size, in.HasRange, in.RangeStart, in.RangeEnd)
	if err != nil {
		if err == ErrInvalidRange {
			return nil, &RangeError{TotalSize: obj.meta.Size}
		}
		return nil, err
	}
	end := int64(0)
	if length > 0 {
		end = start + length - 1
	}
	return &GetObjectOutput{
		Metadata:     cloneObjectMetadata(obj.meta),
		Body:         obj.reader(start, length),
		PartialRange: partial,
		RangeStart:   start,
		RangeEnd:     end,
		TotalSize:    obj.meta.Size,
	}, nil
}

func (m *MemoryBackend) HeadObject(_ context.Context, bucket, name, versionID string) (ObjectMetadata, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	bd, ok := m.buckets[bucket]
	if !ok {
		return ObjectMetadata{}, ErrBucketNotFound
	}
	obj, err := findObjectLocked(bd, name, versionID)
	if err != nil {
		return ObjectMetadata{}, err
	}
	return cloneObjectMetadata(obj.meta), nil
}

func (m *MemoryBackend) DeleteObject(_ context.Context, in DeleteObjectInput) (DeleteObjectOutput, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	bd, ok := m.buckets[in.Bucket]
	if !ok {
		return DeleteObjectOutput{}, ErrBucketNotFound
	}
	if strings.HasPrefix(in.Name, StagingPrefix) {
		delete(bd.staging, in.Name)
		return DeleteObjectOutput{}, nil
	}

	now := m.clock().UTC()
	vers := bd.objects[in.Name]

	if in.VersionID != "" {
		idx := -1
		for i, v := range vers {
			if v.meta.VersionID == in.VersionID {
				idx = i
				break
			}
		}
		if idx < 0 {
			return DeleteObjectOutput{}, nil
		}
		target := vers[idx]
		if !target.meta.DeleteMarker && isLocked(target.meta, now, in.BypassGovernance) {
			return DeleteObjectOutput{}, ErrAccessDenied
		}
		vers = append(vers[:idx], vers[idx+1:]...)
		if len(vers) == 0 {
			delete(bd.objects, in.Name)
		} else {
			for i, v := range vers {
				v.meta.IsLatest = (i == 0)
			}
			bd.objects[in.Name] = vers
		}
		return DeleteObjectOutput{VersionID: in.VersionID, DeleteMarker: target.meta.DeleteMarker}, nil
	}

	if bd.info.Versioning == "Enabled" && !in.HardDelete {
		gen := m.newGen()
		verID := strconv.FormatInt(gen, 10)
		for _, v := range vers {
			v.meta.IsLatest = false
		}
		dm := &storedObject{
			meta: ObjectMetadata{
				Bucket:       in.Bucket,
				Name:         in.Name,
				VersionID:    verID,
				Generation:   gen,
				Created:      now,
				Updated:      now,
				DeleteMarker: true,
				IsLatest:     true,
			},
		}
		bd.objects[in.Name] = append([]*storedObject{dm}, vers...)
		return DeleteObjectOutput{VersionID: verID, DeleteMarker: true}, nil
	}

	if len(vers) > 0 && !in.HardDelete && isLocked(vers[0].meta, now, in.BypassGovernance) {
		return DeleteObjectOutput{}, ErrAccessDenied
	}
	delete(bd.objects, in.Name)
	return DeleteObjectOutput{}, nil
}

func (m *MemoryBackend) CopyObject(_ context.Context, in CopyObjectInput) (ObjectMetadata, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	srcBD, ok := m.buckets[in.SrcBucket]
	if !ok {
		return ObjectMetadata{}, ErrBucketNotFound
	}
	dstBD, ok := m.buckets[in.DstBucket]
	if !ok {
		return ObjectMetadata{}, ErrBucketNotFound
	}
	srcObj, err := findObjectLocked(srcBD, in.SrcName, in.SrcVersionID)
	if err != nil {
		return ObjectMetadata{}, err
	}
	if err := CheckPreconditions(&srcObj.meta, in.SrcIfMatch, in.SrcIfUnmodifiedSince, in.SrcIfNoneMatch, in.SrcIfModifiedSince, true); err != nil {
		return ObjectMetadata{}, err
	}

	start := int64(0)
	length := srcObj.meta.Size
	if in.HasSrcRange {
		var partial bool
		start, length, partial, err = resolveRange(srcObj.meta.Size, true, in.SrcRangeStart, in.SrcRangeEnd)
		if err != nil {
			if err == ErrInvalidRange {
				return ObjectMetadata{}, &RangeError{TotalSize: srcObj.meta.Size}
			}
			return ObjectMetadata{}, err
		}
		_ = partial
	}

	r := srcObj.reader(start, length)
	defer r.Close()
	segs, totalSize, sums, err := streamAndDigest(r)
	if err != nil {
		return ObjectMetadata{}, err
	}

	gen := m.newGen()
	now := m.clock().UTC()
	meta := cloneMap(srcObj.meta.Metadata)
	if in.ReplaceMetadata {
		meta = cloneMap(in.Metadata)
	}
	tags := cloneMap(srcObj.meta.Tags)
	if in.ReplaceTags {
		tags = cloneMap(in.Tags)
	}
	ct := srcObj.meta.ContentType
	if in.ContentType != "" {
		ct = in.ContentType
	}
	sc := srcObj.meta.StorageClass
	s3sc := srcObj.meta.S3StorageClass
	if in.StorageClass != "" {
		sc = in.StorageClass
		s3sc = in.S3StorageClass
	}
	ce := srcObj.meta.ContentEncoding
	if in.ContentEncoding != "" {
		ce = in.ContentEncoding
	}
	cd := srcObj.meta.ContentDisposition
	if in.ContentDisposition != "" {
		cd = in.ContentDisposition
	}
	cl := srcObj.meta.ContentLanguage
	if in.ContentLanguage != "" {
		cl = in.ContentLanguage
	}
	cc := srcObj.meta.CacheControl
	if in.CacheControl != "" {
		cc = in.CacheControl
	}
	isStaging := strings.HasPrefix(in.DstName, StagingPrefix)
	verID := ""
	if !isStaging && dstBD.info.Versioning == "Enabled" {
		verID = strconv.FormatInt(gen, 10)
	}
	lh := srcObj.meta.LegalHold
	if in.LegalHold != nil {
		lh = *in.LegalHold
	}
	ret := cloneRetention(in.Retention)
	if ret == nil && !isStaging && dstBD.info.ObjectLock.Enabled && dstBD.info.ObjectLock.DefaultMode != "" {
		until := now.AddDate(dstBD.info.ObjectLock.DefaultYears, 0, dstBD.info.ObjectLock.DefaultDays)
		ret = &ObjectRetention{Mode: dstBD.info.ObjectLock.DefaultMode, RetainUntil: until}
	}

	dstObj := &storedObject{
		meta: ObjectMetadata{
			Bucket:             in.DstBucket,
			Name:               in.DstName,
			VersionID:          verID,
			Generation:         gen,
			Metageneration:     1,
			Size:               totalSize,
			ContentType:        ct,
			ContentEncoding:    ce,
			ContentDisposition: cd,
			ContentLanguage:    cl,
			CacheControl:       cc,
			ETag:               `"` + sums.MD5Hex + `"`,
			StorageClass:       sc,
			S3StorageClass:     s3sc,
			Metadata:           meta,
			Tags:               tags,
			Checksums:          sums,
			Created:            now,
			Updated:            now,
			Retention:          ret,
			LegalHold:          lh,
			IsLatest:           true,
		},
		segments: segs,
	}
	if isStaging {
		dstBD.staging[in.DstName] = dstObj
		return cloneObjectMetadata(dstObj.meta), nil
	}
	if dstBD.info.Versioning == "Enabled" {
		prev := dstBD.objects[in.DstName]
		for _, v := range prev {
			v.meta.IsLatest = false
		}
		dstBD.objects[in.DstName] = append([]*storedObject{dstObj}, prev...)
	} else {
		dstBD.objects[in.DstName] = []*storedObject{dstObj}
	}
	return cloneObjectMetadata(dstObj.meta), nil
}

func (m *MemoryBackend) ComposeObjects(_ context.Context, in ComposeInput) (ObjectMetadata, error) {
	if len(in.Sources) == 0 {
		return ObjectMetadata{}, ErrInvalidArgument
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	bd, ok := m.buckets[in.Bucket]
	if !ok {
		return ObjectMetadata{}, ErrBucketNotFound
	}
	isStaging := strings.HasPrefix(in.DestName, StagingPrefix)
	if !isStaging && in.IfGenerationMatchZero {
		if vers := bd.objects[in.DestName]; len(vers) > 0 && !vers[0].meta.DeleteMarker {
			return ObjectMetadata{}, ErrPreconditionFailed
		}
	}

	// Build 32-ary balanced compose hierarchy conceptually and flatten segments zero-copy.
	var segs [][]byte
	var readers []io.Reader
	var totalSize int64
	for _, src := range in.Sources {
		srcBD := bd
		if src.Bucket != "" && src.Bucket != in.Bucket {
			other, ok := m.buckets[src.Bucket]
			if !ok {
				return ObjectMetadata{}, ErrBucketNotFound
			}
			srcBD = other
		}
		obj, err := findObjectLocked(srcBD, src.Name, src.VersionID)
		if err != nil {
			return ObjectMetadata{}, err
		}
		for _, seg := range obj.segments {
			segs = append(segs, seg)
			readers = append(readers, bytes.NewReader(seg))
		}
		totalSize += obj.meta.Size
	}

	sums, err := computeChecksumsFromReader(io.MultiReader(readers...))
	if err != nil {
		return ObjectMetadata{}, err
	}
	gen := m.newGen()
	now := m.clock().UTC()
	ct := in.ContentType
	if ct == "" {
		ct = "application/octet-stream"
	}
	sc := in.StorageClass
	if sc == "" {
		sc = "STANDARD"
	}
	etag := `"` + sums.MD5Hex + `"`
	if in.ETagOverride != "" {
		etag = ensureQuotedETag(in.ETagOverride)
	}
	verID := ""
	if !isStaging && bd.info.Versioning == "Enabled" {
		verID = strconv.FormatInt(gen, 10)
	}
	dstObj := &storedObject{
		meta: ObjectMetadata{
			Bucket:             in.Bucket,
			Name:               in.DestName,
			VersionID:          verID,
			Generation:         gen,
			Metageneration:     1,
			Size:               totalSize,
			ContentType:        ct,
			ContentEncoding:    in.ContentEncoding,
			ContentDisposition: in.ContentDisposition,
			ContentLanguage:    in.ContentLanguage,
			CacheControl:       in.CacheControl,
			ETag:               etag,
			StorageClass:       sc,
			S3StorageClass:     in.S3StorageClass,
			Metadata:           cloneMap(in.Metadata),
			Tags:               cloneMap(in.Tags),
			Checksums:          sums,
			Created:            now,
			Updated:            now,
			Retention:          cloneRetention(in.Retention),
			LegalHold:          in.LegalHold,
			IsLatest:           true,
		},
		segments: segs,
	}

	if in.DeleteSources {
		for _, src := range in.Sources {
			if strings.HasPrefix(src.Name, StagingPrefix) {
				delete(bd.staging, src.Name)
			}
		}
	}

	if isStaging {
		bd.staging[in.DestName] = dstObj
		return cloneObjectMetadata(dstObj.meta), nil
	}
	if bd.info.Versioning == "Enabled" {
		prev := bd.objects[in.DestName]
		for _, v := range prev {
			v.meta.IsLatest = false
		}
		bd.objects[in.DestName] = append([]*storedObject{dstObj}, prev...)
	} else {
		bd.objects[in.DestName] = []*storedObject{dstObj}
	}
	return cloneObjectMetadata(dstObj.meta), nil
}

func (m *MemoryBackend) UpdateObject(_ context.Context, in UpdateObjectInput) (ObjectMetadata, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	bd, ok := m.buckets[in.Bucket]
	if !ok {
		return ObjectMetadata{}, ErrBucketNotFound
	}
	obj, err := findObjectLocked(bd, in.Name, in.VersionID)
	if err != nil {
		return ObjectMetadata{}, err
	}
	if in.IfMetagenerationMatch != nil && obj.meta.Metageneration != *in.IfMetagenerationMatch {
		return ObjectMetadata{}, ErrPreconditionFailed
	}
	now := m.clock().UTC()
	if in.ReplaceMetadata {
		obj.meta.Metadata = cloneMap(in.Metadata)
	}
	if in.ReplaceTags {
		obj.meta.Tags = cloneMap(in.Tags)
	}
	if in.StorageClass != nil {
		obj.meta.StorageClass = *in.StorageClass
		obj.meta.S3StorageClass = ""
	}
	if in.ContentType != nil {
		obj.meta.ContentType = *in.ContentType
	}
	if in.ContentEncoding != nil {
		obj.meta.ContentEncoding = *in.ContentEncoding
	}
	if in.ContentDisposition != nil {
		obj.meta.ContentDisposition = *in.ContentDisposition
	}
	if in.ContentLanguage != nil {
		obj.meta.ContentLanguage = *in.ContentLanguage
	}
	if in.CacheControl != nil {
		obj.meta.CacheControl = *in.CacheControl
	}
	if in.LegalHold != nil {
		obj.meta.LegalHold = *in.LegalHold
	}
	if in.ClearRetention {
		if obj.meta.Retention != nil && obj.meta.Retention.RetainUntil.After(now) {
			if obj.meta.Retention.Mode == RetentionCompliance || !in.BypassGovernance {
				return ObjectMetadata{}, ErrAccessDenied
			}
		}
		obj.meta.Retention = nil
	} else if in.Retention != nil {
		if obj.meta.Retention != nil && obj.meta.Retention.RetainUntil.After(now) {
			if in.Retention.RetainUntil.Before(obj.meta.Retention.RetainUntil) &&
				(obj.meta.Retention.Mode == RetentionCompliance || !in.BypassGovernance) {
				return ObjectMetadata{}, ErrAccessDenied
			}
			if obj.meta.Retention.Mode == RetentionCompliance && in.Retention.Mode != RetentionCompliance {
				return ObjectMetadata{}, ErrAccessDenied
			}
		}
		obj.meta.Retention = cloneRetention(in.Retention)
	}
	if !in.SkipMetagenerationBump {
		obj.meta.Metageneration++
	}
	obj.meta.Updated = now
	return cloneObjectMetadata(obj.meta), nil
}

func (m *MemoryBackend) ListObjects(_ context.Context, in ListObjectsInput) (ListObjectsOutput, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	bd, ok := m.buckets[in.Bucket]
	if !ok {
		return ListObjectsOutput{}, ErrBucketNotFound
	}

	maxKeys := in.MaxKeys
	if maxKeys <= 0 {
		maxKeys = 1000
	}

	var allEntries []ObjectMetadata
	for name, vers := range bd.objects {
		if !in.IncludeStaging && strings.HasPrefix(name, StagingPrefix) {
			continue
		}
		if in.Prefix != "" && !strings.HasPrefix(name, in.Prefix) {
			continue
		}
		if in.IncludeVersions {
			for _, v := range vers {
				allEntries = append(allEntries, cloneObjectMetadata(v.meta))
			}
		} else if len(vers) > 0 && !vers[0].meta.DeleteMarker {
			allEntries = append(allEntries, cloneObjectMetadata(vers[0].meta))
		}
	}
	if in.IncludeStaging {
		for name, st := range bd.staging {
			if in.Prefix != "" && !strings.HasPrefix(name, in.Prefix) {
				continue
			}
			allEntries = append(allEntries, cloneObjectMetadata(st.meta))
		}
	}

	sort.Slice(allEntries, func(i, j int) bool {
		if allEntries[i].Name != allEntries[j].Name {
			return allEntries[i].Name < allEntries[j].Name
		}
		return allEntries[i].Generation > allEntries[j].Generation
	})

	type listItem struct {
		isPrefix bool
		prefix   string
		obj      ObjectMetadata
	}
	var merged []listItem
	seenPrefixes := map[string]bool{}
	for _, entry := range allEntries {
		if in.Delimiter != "" {
			rest := strings.TrimPrefix(entry.Name, in.Prefix)
			if idx := strings.Index(rest, in.Delimiter); idx >= 0 {
				cp := in.Prefix + rest[:idx+len(in.Delimiter)]
				if !seenPrefixes[cp] {
					seenPrefixes[cp] = true
					merged = append(merged, listItem{isPrefix: true, prefix: cp})
				}
				continue
			}
		}
		merged = append(merged, listItem{obj: entry})
	}

	sort.SliceStable(merged, func(i, j int) bool {
		ki := merged[i].prefix
		if !merged[i].isPrefix {
			ki = merged[i].obj.Name
		}
		kj := merged[j].prefix
		if !merged[j].isPrefix {
			kj = merged[j].obj.Name
		}
		return ki < kj
	})

	startIdx := 0
	cursor := in.ContinuationToken
	if cursor == "" {
		cursor = in.StartAfter
	}
	if cursor != "" {
		for i, item := range merged {
			key := item.prefix
			if !item.isPrefix {
				key = item.obj.Name
			}
			if key > cursor {
				startIdx = i
				break
			}
			startIdx = len(merged)
		}
	}

	endIdx := startIdx + maxKeys
	isTruncated := false
	nextToken := ""
	if endIdx < len(merged) {
		isTruncated = true
		last := merged[endIdx-1]
		if last.isPrefix {
			nextToken = last.prefix
		} else {
			nextToken = last.obj.Name
		}
	} else {
		endIdx = len(merged)
	}

	var out ListObjectsOutput
	out.IsTruncated = isTruncated
	out.NextToken = nextToken
	for _, item := range merged[startIdx:endIdx] {
		if item.isPrefix {
			out.CommonPrefixes = append(out.CommonPrefixes, item.prefix)
		} else {
			out.Objects = append(out.Objects, item.obj)
		}
	}
	return out, nil
}

func findObjectLocked(bd *bucketData, name, versionID string) (*storedObject, error) {
	if strings.HasPrefix(name, StagingPrefix) {
		obj, ok := bd.staging[name]
		if !ok {
			return nil, ErrObjectNotFound
		}
		return obj, nil
	}
	vers, ok := bd.objects[name]
	if !ok || len(vers) == 0 {
		return nil, ErrObjectNotFound
	}
	if versionID == "" {
		if vers[0].meta.DeleteMarker {
			return nil, ErrObjectNotFound
		}
		return vers[0], nil
	}
	for _, v := range vers {
		if v.meta.VersionID == versionID {
			if v.meta.DeleteMarker {
				return nil, ErrObjectNotFound
			}
			return v, nil
		}
	}
	return nil, ErrObjectNotFound
}

func isLocked(meta ObjectMetadata, now time.Time, bypassGovernance bool) bool {
	if meta.LegalHold {
		return true
	}
	if meta.Retention != nil && meta.Retention.RetainUntil.After(now) {
		if meta.Retention.Mode == RetentionCompliance {
			return true
		}
		if meta.Retention.Mode == RetentionGovernance && !bypassGovernance {
			return true
		}
	}
	return false
}

func resolveRange(size int64, hasRange bool, reqStart, reqEnd int64) (start, length int64, partial bool, err error) {
	if !hasRange {
		return 0, size, false, nil
	}
	if size == 0 {
		return 0, 0, false, ErrInvalidRange
	}
	if reqStart < 0 {
		// Suffix byte range: last -reqStart bytes.
		suffix := -reqStart
		if suffix <= 0 {
			return 0, 0, false, ErrInvalidRange
		}
		if suffix > size {
			suffix = size
		}
		return size - suffix, suffix, true, nil
	}
	if reqStart >= size {
		return 0, 0, false, ErrInvalidRange
	}
	end := reqEnd
	if end < 0 || end >= size {
		end = size - 1
	}
	if end < reqStart {
		return 0, 0, false, ErrInvalidRange
	}
	return reqStart, end - reqStart + 1, true, nil
}

func streamAndDigest(r io.Reader) ([][]byte, int64, Checksums, error) {
	if r == nil {
		sums, err := computeChecksumsFromReader(bytes.NewReader(nil))
		return nil, 0, sums, err
	}
	hMD5 := md5.New()
	hSHA1 := sha1.New()
	hSHA256 := sha256.New()
	hCRC32 := crc32.NewIEEE()
	hCRC32C := crc32.New(crc32cTable)
	hCRC64 := crc64.New(crc64nvmeTable)
	mw := io.MultiWriter(hMD5, hSHA1, hSHA256, hCRC32, hCRC32C, hCRC64)

	var segments [][]byte
	var total int64
	buf := make([]byte, streamBufSize)
	for {
		n, err := r.Read(buf)
		if n > 0 {
			chunk := make([]byte, n)
			copy(chunk, buf[:n])
			segments = append(segments, chunk)
			_, _ = mw.Write(chunk)
			total += int64(n)
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, 0, Checksums{}, err
		}
	}
	return segments, total, finalizeChecksums(hMD5.Sum(nil), hSHA1.Sum(nil), hSHA256.Sum(nil), hCRC32.Sum32(), hCRC32C.Sum32(), hCRC64.Sum64()), nil
}

func computeChecksumsFromReader(r io.Reader) (Checksums, error) {
	hMD5 := md5.New()
	hSHA1 := sha1.New()
	hSHA256 := sha256.New()
	hCRC32 := crc32.NewIEEE()
	hCRC32C := crc32.New(crc32cTable)
	hCRC64 := crc64.New(crc64nvmeTable)
	mw := io.MultiWriter(hMD5, hSHA1, hSHA256, hCRC32, hCRC32C, hCRC64)
	buf := make([]byte, streamBufSize)
	if _, err := io.CopyBuffer(mw, r, buf); err != nil {
		return Checksums{}, err
	}
	return finalizeChecksums(hMD5.Sum(nil), hSHA1.Sum(nil), hSHA256.Sum(nil), hCRC32.Sum32(), hCRC32C.Sum32(), hCRC64.Sum64()), nil
}

func finalizeChecksums(md5Sum, sha1Sum, sha256Sum []byte, c32, c32c uint32, c64 uint64) Checksums {
	var b32 [4]byte
	binary.BigEndian.PutUint32(b32[:], c32)
	var b32c [4]byte
	binary.BigEndian.PutUint32(b32c[:], c32c)
	var b64be [8]byte
	binary.BigEndian.PutUint64(b64be[:], c64)
	var b64le [8]byte
	binary.LittleEndian.PutUint64(b64le[:], c64)
	return Checksums{
		MD5Base64:          base64.StdEncoding.EncodeToString(md5Sum),
		MD5Hex:             hex.EncodeToString(md5Sum),
		CRC32Base64:        base64.StdEncoding.EncodeToString(b32[:]),
		CRC32CBase64:       base64.StdEncoding.EncodeToString(b32c[:]),
		CRC64NVMEBase64:    base64.StdEncoding.EncodeToString(b64be[:]),
		CRC64AzureLEBase64: base64.StdEncoding.EncodeToString(b64le[:]),
		SHA1Base64:         base64.StdEncoding.EncodeToString(sha1Sum),
		SHA256Base64:       base64.StdEncoding.EncodeToString(sha256Sum),
	}
}

func verifyExpectedChecksums(got Checksums, in PutObjectInput) error {
	if in.ExpectedMD5Base64 != "" && in.ExpectedMD5Base64 != got.MD5Base64 {
		return fmt.Errorf("%w: md5 mismatch", ErrBadDigest)
	}
	if in.ExpectedCRC32 != "" && in.ExpectedCRC32 != got.CRC32Base64 {
		return fmt.Errorf("%w: crc32 mismatch", ErrBadDigest)
	}
	if in.ExpectedCRC32C != "" && in.ExpectedCRC32C != got.CRC32CBase64 {
		return fmt.Errorf("%w: crc32c mismatch", ErrBadDigest)
	}
	if in.ExpectedCRC64NVME != "" && in.ExpectedCRC64NVME != got.CRC64NVMEBase64 {
		return fmt.Errorf("%w: crc64nvme mismatch", ErrBadDigest)
	}
	if in.ExpectedCRC64Azure != "" && in.ExpectedCRC64Azure != got.CRC64AzureLEBase64 {
		return fmt.Errorf("%w: azure crc64 mismatch", ErrBadDigest)
	}
	if in.ExpectedSHA1 != "" && in.ExpectedSHA1 != got.SHA1Base64 {
		return fmt.Errorf("%w: sha1 mismatch", ErrBadDigest)
	}
	if in.ExpectedSHA256 != "" && in.ExpectedSHA256 != got.SHA256Base64 {
		return fmt.Errorf("%w: sha256 mismatch", ErrBadDigest)
	}
	return nil
}

func ensureQuotedETag(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return `""`
	}
	if !strings.HasPrefix(s, `"`) {
		s = `"` + s
	}
	if !strings.HasSuffix(s, `"`) {
		s = s + `"`
	}
	return s
}

func cloneMap(m map[string]string) map[string]string {
	if len(m) == 0 {
		return map[string]string{}
	}
	return maps.Clone(m)
}

func cloneRetention(r *ObjectRetention) *ObjectRetention {
	if r == nil {
		return nil
	}
	cp := *r
	return &cp
}

func cloneBucketInfo(b BucketInfo) BucketInfo {
	cp := b
	cp.Tags = cloneMap(b.Tags)
	cp.Lifecycle = bytes.Clone(b.Lifecycle)
	return cp
}

func cloneObjectMetadata(o ObjectMetadata) ObjectMetadata {
	cp := o
	cp.Metadata = cloneMap(o.Metadata)
	cp.Tags = cloneMap(o.Tags)
	cp.Retention = cloneRetention(o.Retention)
	return cp
}

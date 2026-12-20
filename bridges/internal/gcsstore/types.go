package gcsstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

var (
	ErrBucketNotFound        = errors.New("gcsstore: bucket not found")
	ErrBucketAlreadyExists   = errors.New("gcsstore: bucket already exists")
	ErrBucketNotEmpty        = errors.New("gcsstore: bucket not empty")
	ErrObjectNotFound        = errors.New("gcsstore: object not found")
	ErrInvalidRange          = errors.New("gcsstore: requested range not satisfiable")
	ErrPreconditionFailed    = errors.New("gcsstore: precondition failed")
	ErrNotModified           = errors.New("gcsstore: not modified")
	ErrAccessDenied          = errors.New("gcsstore: access denied")
	ErrInvalidArgument       = errors.New("gcsstore: invalid argument")
	ErrBadDigest             = errors.New("gcsstore: checksum or digest mismatch")
	ErrTooManyRequests       = errors.New("gcsstore: upstream rate limit exceeded")
	ErrTooManyComposeSources = errors.New("gcsstore: compose source count exceeds 32")
)

const MaxComposeSources = 32

// RangeError wraps ErrInvalidRange with the total object size for Content-Range: bytes */<total>.
type RangeError struct {
	TotalSize int64
}

func (e *RangeError) Error() string {
	return fmt.Sprintf("%s (total size %d)", ErrInvalidRange.Error(), e.TotalSize)
}

func (e *RangeError) Unwrap() error {
	return ErrInvalidRange
}

// CheckPreconditions evaluates RFC 9110 §13.2.2 conditional headers in canonical order:
// If-Match -> If-Unmodified-Since -> If-None-Match -> If-Modified-Since.
// For writes/copy-sources (isWrite=true), failed If-None-Match / If-Modified-Since returns ErrPreconditionFailed;
// for reads (isWrite=false), they return ErrNotModified.
func CheckPreconditions(meta *ObjectMetadata, ifMatch, ifUnmodifiedSince, ifNoneMatch, ifModifiedSince string, isWrite bool) error {
	im := strings.TrimSpace(ifMatch)
	ius := strings.TrimSpace(ifUnmodifiedSince)
	inm := strings.TrimSpace(ifNoneMatch)
	ims := strings.TrimSpace(ifModifiedSince)

	// Step 1 & 2: If-Match takes precedence over If-Unmodified-Since per RFC 9110 §13.2.2.
	if im != "" {
		if meta == nil || !ETagMatches(im, meta.ETag) {
			return ErrPreconditionFailed
		}
	} else if ius != "" {
		if iusTime, err := http.ParseTime(ius); err == nil && meta != nil {
			modTime := meta.Updated.UTC().Truncate(time.Second)
			if modTime.After(iusTime.UTC()) {
				return ErrPreconditionFailed
			}
		}
	}

	// Step 3 & 4: If-None-Match takes precedence over If-Modified-Since per RFC 9110 §13.2.2.
	if inm != "" {
		if meta != nil && ETagMatches(inm, meta.ETag) {
			if isWrite {
				return ErrPreconditionFailed
			}
			return ErrNotModified
		}
	} else if ims != "" && meta != nil {
		if imsTime, err := http.ParseTime(ims); err == nil {
			modTime := meta.Updated.UTC().Truncate(time.Second)
			if !modTime.After(imsTime.UTC()) {
				if isWrite {
					return ErrPreconditionFailed
				}
				return ErrNotModified
			}
		}
	}

	return nil
}

// ETagMatches evaluates a comma-separated HTTP entity-tag header value (or "*") against objETag.
func ETagMatches(headerVal, objETag string) bool {
	h := strings.TrimSpace(headerVal)
	if h == "" {
		return false
	}
	if h == "*" {
		return true
	}
	norm := func(s string) string {
		s = strings.TrimSpace(s)
		s = strings.TrimPrefix(s, "W/")
		return strings.Trim(s, `"`)
	}
	target := norm(objETag)
	for _, cand := range splitETagList(h) {
		cand = strings.TrimSpace(cand)
		if cand == "" {
			continue
		}
		if cand == "*" {
			return true
		}
		if norm(cand) == target {
			return true
		}
	}
	return false
}

func splitETagList(s string) []string {
	var out []string
	inQuotes := false
	escaped := false
	start := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if escaped {
			escaped = false
			continue
		}
		if c == '\\' && inQuotes {
			escaped = true
			continue
		}
		if c == '"' {
			inQuotes = !inQuotes
			continue
		}
		if c == ',' && !inQuotes {
			out = append(out, s[start:i])
			start = i + 1
		}
	}
	out = append(out, s[start:])
	return out
}

// RetentionMode enumerates object retention modes.
type RetentionMode string

const (
	RetentionGovernance RetentionMode = "GOVERNANCE"
	RetentionCompliance RetentionMode = "COMPLIANCE"
)

// ObjectRetention holds WORM object lock settings.
type ObjectRetention struct {
	Mode        RetentionMode
	RetainUntil time.Time
}

// BucketLockConfig holds bucket-level Object Lock configuration.
type BucketLockConfig struct {
	Enabled      bool
	DefaultMode  RetentionMode
	DefaultDays  int
	DefaultYears int
}

// BucketInfo summarizes a GCS bucket / Azure container / S3 bucket.
type BucketInfo struct {
	Name       string
	Created    time.Time
	Versioning string // "", "Enabled", "Suspended"
	ObjectLock BucketLockConfig
	Tags       map[string]string
	Lifecycle  []byte // raw XML/JSON lifecycle config
}

// Checksums stores computed digests for an object.
type Checksums struct {
	MD5Base64          string
	MD5Hex             string
	CRC32Base64        string
	CRC32CBase64       string
	CRC64NVMEBase64    string // S3 8-byte Big-Endian
	CRC64AzureLEBase64 string // Azure 8-byte Little-Endian
	SHA1Base64         string
	SHA256Base64       string
}

// ObjectMetadata describes a stored object or version.
type ObjectMetadata struct {
	Bucket             string
	Name               string
	VersionID          string
	Generation         int64
	Metageneration     int64
	Size               int64
	ContentType        string
	ContentEncoding    string
	ContentDisposition string
	ContentLanguage    string
	CacheControl       string
	ETag               string // quoted MD5 hex (or multipart-style etag)
	StorageClass       string
	S3StorageClass     string
	Metadata           map[string]string
	Tags               map[string]string
	Checksums          Checksums
	CustomTime         time.Time
	Created            time.Time
	Updated            time.Time
	Retention          *ObjectRetention
	LegalHold          bool
	DeleteMarker       bool
	IsLatest           bool
}

// PutObjectInput specifies object upload parameters.
type PutObjectInput struct {
	Bucket                string
	Name                  string
	Body                  io.Reader
	ContentType           string
	ContentEncoding       string
	ContentDisposition    string
	ContentLanguage       string
	CacheControl          string
	StorageClass          string
	S3StorageClass        string
	Metadata              map[string]string
	Tags                  map[string]string
	Retention             *ObjectRetention
	LegalHold             bool
	CustomTime            time.Time
	IfMatch               string
	IfUnmodifiedSince     string
	IfNoneMatch           string
	IfGenerationMatchZero bool
	IfGenerationMatch     *int64
	ETagOverride          string // optional S3 multipart-style ETag like `"md5-N"`
	ExpectedMD5Base64     string
	ExpectedCRC32         string
	ExpectedCRC32C        string
	ExpectedCRC64NVME     string
	ExpectedCRC64Azure    string
	ExpectedSHA1          string
	ExpectedSHA256        string
	IfMetagenerationMatch *int64
	BypassPrecondition    bool
}

// GetObjectInput specifies object retrieval parameters.
type GetObjectInput struct {
	Bucket            string
	Name              string
	VersionID         string
	HasRange          bool
	RangeStart        int64
	RangeEnd          int64 // inclusive; -1 means to EOF
	IfMatch           string
	IfUnmodifiedSince string
	IfNoneMatch       string
	IfModifiedSince   string
}

// GetObjectOutput holds opened stream and metadata.
type GetObjectOutput struct {
	Metadata     ObjectMetadata
	Body         io.ReadCloser
	PartialRange bool
	RangeStart   int64
	RangeEnd     int64
	TotalSize    int64
}

// DeleteObjectInput specifies object deletion parameters.
type DeleteObjectInput struct {
	Bucket           string
	Name             string
	VersionID        string
	BypassGovernance bool
	HardDelete       bool // bypass versioning delete-marker when deleting staging artifacts
}

// DeleteObjectOutput summarizes deletion.
type DeleteObjectOutput struct {
	VersionID    string
	DeleteMarker bool
}

// CopyObjectInput specifies server-side copy or range-copy parameters.
type CopyObjectInput struct {
	SrcBucket            string
	SrcName              string
	SrcVersionID         string
	SrcIfMatch           string
	SrcIfUnmodifiedSince string
	SrcIfNoneMatch       string
	SrcIfModifiedSince   string
	HasSrcRange          bool
	SrcRangeStart        int64
	SrcRangeEnd          int64
	DstBucket            string
	DstName              string
	ReplaceMetadata      bool
	Metadata             map[string]string
	ContentType          string
	ContentEncoding      string
	ContentDisposition   string
	ContentLanguage      string
	CacheControl         string
	StorageClass         string
	S3StorageClass       string
	Tags                 map[string]string
	ReplaceTags          bool
	Retention            *ObjectRetention
	LegalHold            *bool
}

// ComposeSource identifies one source segment for ComposeObjects.
type ComposeSource struct {
	Bucket    string
	Name      string
	VersionID string
}

// ComposeInput configures multi-object composition (supporting >32 sources via 32-ary DAG).
type ComposeInput struct {
	Bucket                string
	DestName              string
	Sources               []ComposeSource
	ContentType           string
	ContentEncoding       string
	ContentDisposition    string
	ContentLanguage       string
	CacheControl          string
	StorageClass          string
	S3StorageClass        string
	Metadata              map[string]string
	Tags                  map[string]string
	ETagOverride          string
	Retention             *ObjectRetention
	LegalHold             bool
	DeleteSources         bool
	IfGenerationMatchZero bool
}

// UpdateObjectInput mutates object metadata/tags/retention/hold/tier.
type UpdateObjectInput struct {
	Bucket                 string
	Name                   string
	VersionID              string
	ReplaceMetadata        bool
	Metadata               map[string]string
	ReplaceTags            bool
	Tags                   map[string]string
	StorageClass           *string
	ContentType            *string
	ContentEncoding        *string
	ContentDisposition     *string
	ContentLanguage        *string
	CacheControl           *string
	Retention              *ObjectRetention
	ClearRetention         bool
	BypassGovernance       bool
	LegalHold              *bool
	IfMetagenerationMatch  *int64
	SkipMetagenerationBump bool
}

// ListObjectsInput configures object listing.
type ListObjectsInput struct {
	Bucket            string
	Prefix            string
	Delimiter         string
	StartAfter        string
	ContinuationToken string
	MaxKeys           int
	IncludeVersions   bool
	IncludeStaging    bool
}

// ListObjectsOutput holds paged object listing results.
type ListObjectsOutput struct {
	Objects        []ObjectMetadata
	CommonPrefixes []string
	NextToken      string
	IsTruncated    bool
}

// Backend defines the storage backend abstraction used by azblob and s3adv.
type Backend interface {
	CreateBucket(ctx context.Context, bucket string, lockEnabled bool) (BucketInfo, error)
	EnsureBucket(ctx context.Context, bucket string, lockEnabled bool) (BucketInfo, error)
	HeadBucket(ctx context.Context, bucket string) (BucketInfo, error)
	DeleteBucket(ctx context.Context, bucket string) error
	ListBuckets(ctx context.Context) ([]BucketInfo, error)

	SetBucketVersioning(ctx context.Context, bucket, status string) error
	SetBucketTags(ctx context.Context, bucket string, tags map[string]string) error
	GetBucketTags(ctx context.Context, bucket string) (map[string]string, error)
	SetBucketObjectLock(ctx context.Context, bucket string, cfg BucketLockConfig) error
	GetBucketObjectLock(ctx context.Context, bucket string) (BucketLockConfig, error)
	SetBucketLifecycle(ctx context.Context, bucket string, raw []byte) error
	GetBucketLifecycle(ctx context.Context, bucket string) ([]byte, error)

	PutObject(ctx context.Context, in PutObjectInput) (ObjectMetadata, error)
	GetObject(ctx context.Context, in GetObjectInput) (*GetObjectOutput, error)
	HeadObject(ctx context.Context, bucket, name, versionID string) (ObjectMetadata, error)
	DeleteObject(ctx context.Context, in DeleteObjectInput) (DeleteObjectOutput, error)
	CopyObject(ctx context.Context, in CopyObjectInput) (ObjectMetadata, error)
	ComposeObjects(ctx context.Context, in ComposeInput) (ObjectMetadata, error)
	UpdateObject(ctx context.Context, in UpdateObjectInput) (ObjectMetadata, error)
	ListObjects(ctx context.Context, in ListObjectsInput) (ListObjectsOutput, error)
}

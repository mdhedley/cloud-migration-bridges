package s3adv

import (
	"bufio"
	"bytes"
	"context"
	"crypto/md5"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"hash/crc64"
	"io"
	"maps"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"cloud.google.com/go/storage"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	CRC64NVMEPoly     uint64 = 0x9A6C9329AC4BC9B5
	MinMPUPartSize    int64  = 5 * 1024 * 1024
	MaxComposeSources        = 32
	StagingPrefix            = "_bridge_staging/"
)

var (
	crc32cTable    = crc32.MakeTable(crc32.Castagnoli)
	crc64nvmeTable = crc64.MakeTable(CRC64NVMEPoly)

	ErrNoSuchBucket       = errors.New("s3adv: NoSuchBucket")
	ErrNoSuchKey          = errors.New("s3adv: NoSuchKey")
	ErrNoSuchUpload       = errors.New("s3adv: NoSuchUpload")
	ErrInvalidPartOrder   = errors.New("s3adv: InvalidPartOrder")
	ErrInvalidPart        = errors.New("s3adv: InvalidPart")
	ErrEntityTooSmall     = errors.New("s3adv: EntityTooSmall")
	ErrMalformedXML       = errors.New("s3adv: MalformedXML")
	ErrInvalidRange       = errors.New("s3adv: InvalidRange")
	ErrPreconditionFailed = errors.New("s3adv: PreconditionFailed")
	ErrSlowDown           = errors.New("s3adv: SlowDown")
	ErrAccessDenied       = errors.New("s3adv: AccessDenied")
)

func CRC32Base64(data []byte) string {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], crc32.ChecksumIEEE(data))
	return base64.StdEncoding.EncodeToString(b[:])
}

func CRC32CBase64(data []byte) string {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], crc32.Checksum(data, crc32cTable))
	return base64.StdEncoding.EncodeToString(b[:])
}

// CRC64NVMES3Base64 returns Base64 8-byte Big-Endian CRC64NVME matching x-amz-checksum-crc64nvme.
func CRC64NVMES3Base64(data []byte) string {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], crc64.Checksum(data, crc64nvmeTable))
	return base64.StdEncoding.EncodeToString(b[:])
}

func StripAWSChunkedEncoding(headerVal string) string {
	var kept []string
	for _, tok := range strings.Split(headerVal, ",") {
		t := strings.TrimSpace(tok)
		if t != "" && !strings.EqualFold(t, "aws-chunked") {
			kept = append(kept, t)
		}
	}
	return strings.Join(kept, ", ")
}

func DecodeAWSChunked(r io.Reader) ([]byte, map[string]string, error) {
	br := bufio.NewReader(r)
	var out bytes.Buffer
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return nil, nil, fmt.Errorf("s3adv: reading chunk header: %w", err)
		}
		line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
		sizeHex, _, _ := strings.Cut(line, ";")
		n, err := strconv.ParseInt(strings.TrimSpace(sizeHex), 16, 64)
		if err != nil || n < 0 {
			return nil, nil, errors.New("s3adv: invalid aws-chunked size")
		}
		if n == 0 {
			break
		}
		if _, err := io.CopyN(&out, br, n); err != nil {
			return nil, nil, err
		}
		if _, err := br.Discard(2); err != nil {
			return nil, nil, err
		}
	}
	trailers := make(map[string]string)
	for {
		line, err := br.ReadString('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, nil, err
		}
		trimmed := strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
		if trimmed == "" {
			break
		}
		if k, v, ok := strings.Cut(trimmed, ":"); ok {
			trailers[strings.ToLower(strings.TrimSpace(k))] = strings.TrimSpace(v)
		}
		if errors.Is(err, io.EOF) {
			break
		}
	}
	return out.Bytes(), trailers, nil
}

type CompletedPart struct {
	PartNumber int
	ETag       string
	Size       int64
}

type GetObjectOutput struct {
	Body                 []byte
	ContentLength        int64
	ETag                 string
	ChecksumCRC32        string
	ServerSideEncryption string
}

type DeleteObjectError struct {
	Key     string
	Code    string
	Message string
}

type DeleteObjectsResult struct {
	Deleted []string
	Errors  []DeleteObjectError
}

type ObjectInfo struct {
	Key  string
	Size int64
	ETag string
}

type ListObjectsV2Options struct {
	Prefix    string
	Delimiter string
	MaxKeys   int
}

type ListObjectsV2Output struct {
	Name           string
	KeyCount       int
	Contents       []ObjectInfo
	CommonPrefixes []string
	IsTruncated    bool
}

type mpuPart struct {
	name string
	etag string
	size int64
}

type mpuState struct {
	bucket string
	key    string
	parts  map[int]mpuPart
}

type Client struct {
	base    *core.BridgeClient[*storage.Client]
	mu      *sync.Mutex
	uploads map[string]*mpuState
}

func NewClient(native *storage.Client, opts ...core.ClientOption) (*Client, error) {
	if native == nil {
		return nil, errors.New("s3adv: native storage.Client must not be nil")
	}
	bc, err := core.NewBridgeClient(native, opts...)
	if err != nil {
		return nil, err
	}
	return &Client{
		base:    bc,
		mu:      &sync.Mutex{},
		uploads: make(map[string]*mpuState),
	}, nil
}

func (c *Client) Native() *storage.Client { return c.base.Native() }

func (c *Client) ForAuditActor(actor core.AuditActor) *Client {
	return &Client{
		base:    c.base.WithBoundAuditActor(actor),
		mu:      c.mu,
		uploads: c.uploads,
	}
}

func (c *Client) PutObject(ctx context.Context, bucket, key string, body []byte, contentType string) (string, error) {
	hdrs := c.base.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "s3.PutObject", Table: bucket})
	w := c.base.Native().Bucket(bucket).Object(key).NewWriter(ctx)
	if contentType == "" {
		contentType = "binary/octet-stream"
	}
	w.ContentType = contentType
	w.Metadata = maps.Clone(hdrs.GCSHeaders)
	if _, err := io.Copy(w, bytes.NewReader(body)); err != nil {
		_ = w.Close()
		return "", MapError(err, true)
	}
	if err := w.Close(); err != nil {
		return "", MapError(err, true)
	}
	return CRC64NVMES3Base64(body), nil
}

func (c *Client) GetObject(ctx context.Context, bucket, key string) (*GetObjectOutput, error) {
	return c.getObject(ctx, bucket, key, 0, -1, false)
}

func (c *Client) GetObjectRange(ctx context.Context, bucket, key, rangeHeader string) (*GetObjectOutput, error) {
	offset, length, err := parseByteRange(rangeHeader)
	if err != nil {
		return nil, err
	}
	return c.getObject(ctx, bucket, key, offset, length, true)
}

func (c *Client) getObject(ctx context.Context, bucket, key string, offset, length int64, ranged bool) (*GetObjectOutput, error) {
	_ = c.base.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "s3.GetObject", Table: bucket})
	obj := c.base.Native().Bucket(bucket).Object(key)
	var (
		r   *storage.Reader
		err error
	)
	if ranged {
		r, err = obj.NewRangeReader(ctx, offset, length)
	} else {
		r, err = obj.NewReader(ctx)
	}
	if err != nil {
		return nil, MapError(err, true)
	}
	defer func() { _ = r.Close() }()

	data, err := io.ReadAll(r)
	if err != nil {
		return nil, MapError(err, true)
	}
	sum := md5.Sum(data)
	return &GetObjectOutput{
		Body:                 data,
		ContentLength:        int64(len(data)),
		ETag:                 fmt.Sprintf("%q", hex.EncodeToString(sum[:])),
		ChecksumCRC32:        CRC32Base64(data),
		ServerSideEncryption: "AES256",
	}, nil
}

func isASCIIDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func parseByteRange(rangeHeader string) (offset, length int64, err error) {
	trimmed := strings.TrimSpace(rangeHeader)
	if len(trimmed) < 6 || !strings.EqualFold(trimmed[:6], "bytes=") {
		return 0, 0, fmt.Errorf("%w: unsupported Range header %q", ErrInvalidRange, rangeHeader)
	}
	spec := strings.TrimSpace(trimmed[6:])
	startStr, endStr, ok := strings.Cut(spec, "-")
	if !ok {
		return 0, 0, fmt.Errorf("%w: malformed Range header %q", ErrInvalidRange, rangeHeader)
	}
	startStr = strings.TrimSpace(startStr)
	endStr = strings.TrimSpace(endStr)
	if startStr == "" && endStr == "" {
		return 0, 0, fmt.Errorf("%w: empty byte range %q", ErrInvalidRange, rangeHeader)
	}
	if startStr == "" {
		if !isASCIIDigits(endStr) {
			return 0, 0, fmt.Errorf("%w: invalid suffix %q", ErrInvalidRange, rangeHeader)
		}
		suffix, perr := strconv.ParseInt(endStr, 10, 64)
		if perr != nil || suffix <= 0 {
			return 0, 0, fmt.Errorf("%w: invalid suffix length %q", ErrInvalidRange, rangeHeader)
		}
		return -suffix, -1, nil
	}
	if !isASCIIDigits(startStr) {
		return 0, 0, fmt.Errorf("%w: invalid start %q", ErrInvalidRange, rangeHeader)
	}
	start, perr := strconv.ParseInt(startStr, 10, 64)
	if perr != nil || start < 0 {
		return 0, 0, fmt.Errorf("%w: invalid start %q", ErrInvalidRange, rangeHeader)
	}
	if endStr == "" {
		return start, -1, nil
	}
	if !isASCIIDigits(endStr) {
		return 0, 0, fmt.Errorf("%w: invalid end %q", ErrInvalidRange, rangeHeader)
	}
	end, perr := strconv.ParseInt(endStr, 10, 64)
	if perr != nil || start > end {
		return 0, 0, fmt.Errorf("%w: range start exceeds end %q", ErrInvalidRange, rangeHeader)
	}
	if end-start == math.MaxInt64 {
		return 0, 0, fmt.Errorf("%w: range length overflow %q", ErrInvalidRange, rangeHeader)
	}
	return start, end - start + 1, nil
}

func (c *Client) DeleteObject(ctx context.Context, bucket, key string) error {
	_ = c.base.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "s3.DeleteObject", Table: bucket})
	err := c.base.Native().Bucket(bucket).Object(key).Delete(ctx)
	if mapped := MapError(err, true); mapped != nil && !errors.Is(mapped, ErrNoSuchKey) {
		return mapped
	}
	return nil
}

func (c *Client) DeleteObjects(ctx context.Context, bucket string, keys []string, quiet bool) (*DeleteObjectsResult, error) {
	_ = c.base.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "s3.DeleteObjects", Table: bucket})
	res := &DeleteObjectsResult{
		Deleted: []string{},
		Errors:  []DeleteObjectError{},
	}
	bkt := c.base.Native().Bucket(bucket)
	for _, key := range keys {
		err := bkt.Object(key).Delete(ctx)
		if mapped := MapError(err, true); mapped != nil && !errors.Is(mapped, ErrNoSuchKey) {
			res.Errors = append(res.Errors, DeleteObjectError{
				Key:     key,
				Code:    s3ErrorCode(mapped),
				Message: err.Error(),
			})
			continue
		}
		if !quiet {
			res.Deleted = append(res.Deleted, key)
		}
	}
	return res, nil
}

func s3ErrorCode(err error) string {
	switch {
	case errors.Is(err, ErrAccessDenied):
		return "AccessDenied"
	case errors.Is(err, ErrNoSuchBucket):
		return "NoSuchBucket"
	case errors.Is(err, ErrSlowDown):
		return "SlowDown"
	case errors.Is(err, ErrPreconditionFailed):
		return "PreconditionFailed"
	default:
		return "InternalError"
	}
}

func (c *Client) ListObjectsV2(ctx context.Context, bucket string, opts ListObjectsV2Options) (*ListObjectsV2Output, error) {
	_ = c.base.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "s3.ListObjectsV2", Table: bucket})
	maxKeys := opts.MaxKeys
	if maxKeys <= 0 {
		maxKeys = 1000
	}
	it := c.base.Native().Bucket(bucket).Objects(ctx, &storage.Query{
		Prefix:    opts.Prefix,
		Delimiter: opts.Delimiter,
	})
	contents := []ObjectInfo{}
	var commonPrefixes []string
	isTruncated := false
	for {
		attrs, err := it.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return nil, MapError(err, false)
		}
		if attrs.Name == "" {
			if attrs.Prefix != "" && !strings.HasPrefix(attrs.Prefix, StagingPrefix) {
				if len(contents)+len(commonPrefixes) >= maxKeys {
					isTruncated = true
					break
				}
				commonPrefixes = append(commonPrefixes, attrs.Prefix)
			}
			continue
		}
		if strings.HasPrefix(attrs.Name, StagingPrefix) {
			continue
		}
		if len(contents)+len(commonPrefixes) >= maxKeys {
			isTruncated = true
			break
		}
		etag := strings.Trim(attrs.Etag, `"`)
		if etag == "" {
			etag = "1"
		}
		contents = append(contents, ObjectInfo{
			Key:  attrs.Name,
			Size: attrs.Size,
			ETag: fmt.Sprintf("%q", etag),
		})
	}
	return &ListObjectsV2Output{
		Name:           bucket,
		KeyCount:       len(contents) + len(commonPrefixes),
		Contents:       contents,
		CommonPrefixes: commonPrefixes,
		IsTruncated:    isTruncated,
	}, nil
}

func (c *Client) GetBucketTagging(ctx context.Context, bucket string) (map[string]string, error) {
	_ = c.base.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "s3.GetBucketTagging", Table: bucket})
	attrs, err := c.base.Native().Bucket(bucket).Attrs(ctx)
	if err != nil {
		return nil, MapError(err, false)
	}
	if len(attrs.Labels) == 0 {
		return map[string]string{}, nil
	}
	return maps.Clone(attrs.Labels), nil
}

func randomHex16() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func (c *Client) CreateMultipartUpload(ctx context.Context, bucket, key string) (string, error) {
	_ = c.base.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "s3.CreateMultipartUpload", Table: bucket})
	uid, err := randomHex16()
	if err != nil {
		return "", err
	}
	c.mu.Lock()
	c.uploads[uid] = &mpuState{
		bucket: bucket,
		key:    key,
		parts:  make(map[int]mpuPart),
	}
	c.mu.Unlock()
	return uid, nil
}

func (c *Client) UploadPart(ctx context.Context, bucket, key, uploadID string, partNumber int, body []byte) (string, error) {
	if partNumber <= 0 {
		return "", ErrInvalidPart
	}
	c.mu.Lock()
	up, ok := c.uploads[uploadID]
	valid := ok && up.bucket == bucket && up.key == key
	c.mu.Unlock()
	if !valid {
		return "", ErrNoSuchUpload
	}

	hdrs := c.base.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "s3.UploadPart", Table: bucket})
	stagingName := fmt.Sprintf("%smpu/%s/part-%05d", StagingPrefix, uploadID, partNumber)
	w := c.base.Native().Bucket(bucket).Object(stagingName).NewWriter(ctx)
	w.ContentType = "application/octet-stream"
	w.Metadata = maps.Clone(hdrs.GCSHeaders)
	if _, err := io.Copy(w, bytes.NewReader(body)); err != nil {
		_ = w.Close()
		return "", MapError(err, true)
	}
	if err := w.Close(); err != nil {
		return "", MapError(err, true)
	}

	sum := md5.Sum(body)
	etag := fmt.Sprintf("%q", hex.EncodeToString(sum[:]))

	c.mu.Lock()
	cur, still := c.uploads[uploadID]
	if !still || cur != up {
		c.mu.Unlock()
		_ = c.base.Native().Bucket(bucket).Object(stagingName).Delete(ctx)
		return "", ErrNoSuchUpload
	}
	cur.parts[partNumber] = mpuPart{
		name: stagingName,
		etag: etag,
		size: int64(len(body)),
	}
	c.mu.Unlock()
	return etag, nil
}

func (c *Client) CompleteMultipartUpload(ctx context.Context, bucket, key, uploadID string, parts []CompletedPart) (string, error) {
	hdrs := c.base.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "s3.CompleteMultipartUpload", Table: bucket})
	c.mu.Lock()
	up, ok := c.uploads[uploadID]
	if !ok || up.bucket != bucket || up.key != key {
		c.mu.Unlock()
		return "", ErrNoSuchUpload
	}
	if len(parts) == 0 {
		c.mu.Unlock()
		return "", ErrMalformedXML
	}
	resolved := make([]CompletedPart, 0, len(parts))
	sourceNames := make([]string, 0, len(parts))
	prev := 0
	for _, p := range parts {
		if p.PartNumber <= prev {
			c.mu.Unlock()
			return "", ErrInvalidPartOrder
		}
		prev = p.PartNumber
		staged, exists := up.parts[p.PartNumber]
		if !exists || strings.Trim(staged.etag, `"`) != strings.Trim(p.ETag, `"`) {
			c.mu.Unlock()
			return "", ErrInvalidPart
		}
		resolved = append(resolved, CompletedPart{
			PartNumber: p.PartNumber,
			ETag:       staged.etag,
			Size:       staged.size,
		})
		sourceNames = append(sourceNames, staged.name)
	}
	c.mu.Unlock()

	if err := c.ValidateMultipartParts(resolved); err != nil {
		return "", err
	}

	bkt := c.base.Native().Bucket(bucket)
	layer := make([]string, len(sourceNames))
	copy(layer, sourceNames)
	var intermediates []string
	defer func() {
		for _, tmp := range intermediates {
			_ = bkt.Object(tmp).Delete(ctx)
		}
	}()

	level := 0
	for len(layer) > MaxComposeSources {
		var next []string
		for i := 0; i < len(layer); i += MaxComposeSources {
			end := i + MaxComposeSources
			if end > len(layer) {
				end = len(layer)
			}
			srcs := make([]*storage.ObjectHandle, 0, end-i)
			for _, name := range layer[i:end] {
				srcs = append(srcs, bkt.Object(name))
			}
			suffix, err := randomHex16()
			if err != nil {
				return "", err
			}
			tmpName := fmt.Sprintf("%scompose/%s-%d-%d", StagingPrefix, suffix, level, i)
			if _, err := bkt.Object(tmpName).ComposerFrom(srcs...).Run(ctx); err != nil {
				return "", MapError(err, true)
			}
			intermediates = append(intermediates, tmpName)
			next = append(next, tmpName)
		}
		layer = next
		level++
	}

	finalSrcs := make([]*storage.ObjectHandle, 0, len(layer))
	for _, name := range layer {
		finalSrcs = append(finalSrcs, bkt.Object(name))
	}
	composer := bkt.Object(key).ComposerFrom(finalSrcs...)
	if len(hdrs.GCSHeaders) > 0 {
		composer.Metadata = maps.Clone(hdrs.GCSHeaders)
	}
	attrs, err := composer.Run(ctx)
	if err != nil {
		return "", MapError(err, true)
	}

	c.mu.Lock()
	if cur, still := c.uploads[uploadID]; still && cur == up {
		delete(c.uploads, uploadID)
	}
	c.mu.Unlock()

	for _, partObj := range sourceNames {
		_ = bkt.Object(partObj).Delete(ctx)
	}

	if attrs != nil && attrs.Etag != "" {
		return fmt.Sprintf("%q", strings.Trim(attrs.Etag, `"`)), nil
	}
	return fmt.Sprintf("%q", fmt.Sprintf("%s-%d", uploadID, len(resolved))), nil
}

func (c *Client) ValidateMultipartParts(parts []CompletedPart) error {
	if len(parts) == 0 {
		return fmt.Errorf("%w: empty multipart upload", ErrMalformedXML)
	}
	prev := 0
	for _, p := range parts {
		if p.PartNumber <= prev {
			return ErrInvalidPartOrder
		}
		prev = p.PartNumber
	}
	for i := 0; i < len(parts)-1; i++ {
		if parts[i].Size < MinMPUPartSize {
			return ErrEntityTooSmall
		}
	}
	return nil
}

func MapError(err error, keyOp bool) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, storage.ErrBucketNotExist) {
		return ErrNoSuchBucket
	}
	if errors.Is(err, storage.ErrObjectNotExist) {
		if keyOp {
			return ErrNoSuchKey
		}
		return ErrNoSuchBucket
	}
	var gerr *googleapi.Error
	if errors.As(err, &gerr) {
		switch gerr.Code {
		case 404:
			if keyOp {
				return ErrNoSuchKey
			}
			return ErrNoSuchBucket
		case 403:
			return fmt.Errorf("%w: %v", ErrAccessDenied, err)
		case 412:
			return fmt.Errorf("%w: %v", ErrPreconditionFailed, err)
		case http.StatusRequestedRangeNotSatisfiable:
			return fmt.Errorf("%w: %v", ErrInvalidRange, err)
		case 429, 503:
			return fmt.Errorf("%w: %v", ErrSlowDown, err)
		}
	}
	if st, ok := status.FromError(err); ok {
		switch st.Code() {
		case codes.NotFound:
			if keyOp {
				return ErrNoSuchKey
			}
			return ErrNoSuchBucket
		case codes.PermissionDenied:
			return fmt.Errorf("%w: %v", ErrAccessDenied, err)
		case codes.FailedPrecondition:
			return fmt.Errorf("%w: %v", ErrPreconditionFailed, err)
		case codes.OutOfRange:
			return fmt.Errorf("%w: %v", ErrInvalidRange, err)
		case codes.Unavailable, codes.ResourceExhausted:
			return fmt.Errorf("%w: %v", ErrSlowDown, err)
		default:
			return err
		}
	}
	return err
}

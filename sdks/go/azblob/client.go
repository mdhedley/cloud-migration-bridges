package azblob

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc64"
	"io"
	"maps"
	"net/http"
	"strings"
	"sync"

	"cloud.google.com/go/storage"
	"github.com/google/uuid"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	CRC64NVMEPoly      uint64 = 0x9A6C9329AC4BC9B5
	MaxComposeSources         = 32
	StagingPrefix             = "_bridge_staging/"
	MaxRangeCRC64Bytes int64  = 4 << 20
)

var crc64NVMETable = crc64.MakeTable(CRC64NVMEPoly)

var (
	ErrContainerNotFound = errors.New("azblob: container not found")
	ErrBlobNotFound      = errors.New("azblob: blob not found")
	ErrInvalidPageRange  = errors.New("azblob: page range must be 512-byte aligned")
	ErrInvalidRange      = errors.New("azblob: invalid range")
	ErrInvalidRangeCRC64 = errors.New("azblob: x-ms-range-get-content-crc64 requires range in [1, 4194304] bytes")
	ErrInvalidBlockList  = errors.New("azblob: invalid block list")
	ErrConditionNotMet   = errors.New("azblob: condition not met")
	ErrBlobAlreadyExists = errors.New("azblob: blob already exists")
	ErrInvalidTier       = errors.New("azblob: invalid blob access tier")
	ErrLeaseConflict     = errors.New("azblob: lease conflict")
	ErrAccessDenied      = errors.New("azblob: access denied")
	ErrServiceBusy       = errors.New("azblob: service busy")
)

// CRC64NVMEAzureBase64 returns Base64 8-byte Little-Endian Rocksoft CRC-64/NVME matching x-ms-content-crc64.
func CRC64NVMEAzureBase64(data []byte) string {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], crc64.Checksum(data, crc64NVMETable))
	return base64.StdEncoding.EncodeToString(b[:])
}

// MD5Base64 returns Base64 16-byte MD5 digest.
func MD5Base64(data []byte) string {
	sum := md5.Sum(data)
	return base64.StdEncoding.EncodeToString(sum[:])
}

// ValidateRangeCRC64Length validates that a range requested with
// x-ms-range-get-content-crc64=true is positive and within Azure's 4 MiB cap.
func ValidateRangeCRC64Length(length int64) error {
	if length <= 0 || length > MaxRangeCRC64Bytes {
		return fmt.Errorf("%w: got %d", ErrInvalidRangeCRC64, length)
	}
	return nil
}

// LeaseHandle tracks a blob/container lease locally.
type LeaseHandle struct {
	mu      sync.Mutex
	leaseID string
	active  bool
}

func NewLeaseHandle(leaseID string) *LeaseHandle {
	if strings.TrimSpace(leaseID) == "" {
		leaseID = uuid.NewString()
	}
	return &LeaseHandle{leaseID: leaseID}
}

func (l *LeaseHandle) ID() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.leaseID
}

func (l *LeaseHandle) Acquire(durationSeconds int) (string, error) {
	if durationSeconds != -1 && (durationSeconds < 15 || durationSeconds > 60) {
		return "", errors.New("azblob: lease duration must be -1 or 15..60")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.active {
		return "", ErrLeaseConflict
	}
	l.active = true
	return l.leaseID, nil
}

func (l *LeaseHandle) Renew(durationSeconds int) error {
	if durationSeconds != -1 && (durationSeconds < 15 || durationSeconds > 60) {
		return errors.New("azblob: lease duration must be -1 or 15..60")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.active {
		return ErrLeaseConflict
	}
	return nil
}

func (l *LeaseHandle) Change(proposedLeaseID string) (string, error) {
	if strings.TrimSpace(proposedLeaseID) == "" {
		return "", errors.New("azblob: proposed lease ID must not be empty")
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.active {
		return "", ErrLeaseConflict
	}
	l.leaseID = proposedLeaseID
	return l.leaseID, nil
}

func (l *LeaseHandle) Release() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.active {
		return ErrLeaseConflict
	}
	l.active = false
	return nil
}

// Client wraps *storage.Client with Stage 2 Azure Blob helpers and audit propagation.
type Client struct {
	base   *core.BridgeClient[*storage.Client]
	mu     *sync.Mutex
	staged map[string]string
}

func NewClient(native *storage.Client, opts ...core.ClientOption) (*Client, error) {
	if native == nil {
		return nil, errors.New("azblob: native storage.Client must not be nil")
	}
	bc, err := core.NewBridgeClient(native, opts...)
	if err != nil {
		return nil, err
	}
	return &Client{
		base:   bc,
		mu:     &sync.Mutex{},
		staged: make(map[string]string),
	}, nil
}

func (c *Client) Native() *storage.Client { return c.base.Native() }

func (c *Client) ForAuditActor(actor core.AuditActor) *Client {
	return &Client{
		base:   c.base.WithBoundAuditActor(actor),
		mu:     c.mu,
		staged: c.staged,
	}
}

func (c *Client) AcquireLease(durationSeconds int) (*LeaseHandle, error) {
	lease := NewLeaseHandle("")
	if _, err := lease.Acquire(durationSeconds); err != nil {
		return nil, err
	}
	return lease, nil
}

func (c *Client) UploadBlockBlob(ctx context.Context, container, blobName string, data []byte, contentType string) (crc64B64, md5B64 string, err error) {
	hdrs := c.base.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "blob.PutBlob", Table: container})
	obj := c.base.Native().Bucket(container).Object(blobName)
	w := obj.NewWriter(ctx)
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	w.ContentType = contentType
	w.Metadata = maps.Clone(hdrs.GCSHeaders)
	if _, err := io.Copy(w, bytes.NewReader(data)); err != nil {
		_ = w.Close()
		return "", "", MapError(err, false)
	}
	if err := w.Close(); err != nil {
		return "", "", MapError(err, false)
	}
	return CRC64NVMEAzureBase64(data), MD5Base64(data), nil
}

func (c *Client) DownloadBlob(ctx context.Context, container, blobName string) ([]byte, error) {
	return c.downloadBlob(ctx, container, blobName, 0, -1, false)
}

func (c *Client) DownloadBlobRange(ctx context.Context, container, blobName string, offset, length int64) ([]byte, error) {
	return c.downloadBlob(ctx, container, blobName, offset, length, true)
}

func (c *Client) downloadBlob(ctx context.Context, container, blobName string, offset, length int64, ranged bool) ([]byte, error) {
	_ = c.base.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "blob.GetBlob", Table: container})
	obj := c.base.Native().Bucket(container).Object(blobName)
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
	return data, nil
}

func (c *Client) DeleteBlob(ctx context.Context, container, blobName string) error {
	_ = c.base.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "blob.DeleteBlob", Table: container})
	if err := c.base.Native().Bucket(container).Object(blobName).Delete(ctx); err != nil {
		return MapError(err, true)
	}
	return nil
}

func (c *Client) ListContainers(ctx context.Context, projectID, prefix string) ([]string, error) {
	_ = c.base.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "blob.ListContainers"})
	it := c.base.Native().Buckets(ctx, projectID)
	it.Prefix = prefix
	var names []string
	for {
		attrs, err := it.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return nil, MapError(err, false)
		}
		names = append(names, attrs.Name)
	}
	return names, nil
}

func (c *Client) ListBlobs(ctx context.Context, container, prefix string) ([]string, error) {
	_ = c.base.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "blob.ListBlobs", Table: container})
	it := c.base.Native().Bucket(container).Objects(ctx, &storage.Query{Prefix: prefix})
	var names []string
	for {
		attrs, err := it.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return nil, MapError(err, false)
		}
		if !strings.HasPrefix(attrs.Name, StagingPrefix) {
			names = append(names, attrs.Name)
		}
	}
	return names, nil
}

func stageKey(container, blobName, blockID string) string {
	return container + "\x00" + blobName + "\x00" + blockID
}

func (c *Client) StageBlock(ctx context.Context, container, blobName, blockID string, data []byte) (string, error) {
	if blockID == "" {
		return "", fmt.Errorf("%w: empty block ID", ErrInvalidBlockList)
	}
	hdrs := c.base.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "blob.PutBlock", Table: container})
	safe := base64.RawURLEncoding.EncodeToString([]byte(blockID))
	stagingName := fmt.Sprintf("%sblocks/%s/%s", StagingPrefix, blobName, safe)
	w := c.base.Native().Bucket(container).Object(stagingName).NewWriter(ctx)
	w.ContentType = "application/octet-stream"
	w.Metadata = maps.Clone(hdrs.GCSHeaders)
	if _, err := io.Copy(w, bytes.NewReader(data)); err != nil {
		_ = w.Close()
		return "", MapError(err, true)
	}
	if err := w.Close(); err != nil {
		return "", MapError(err, true)
	}
	c.mu.Lock()
	c.staged[stageKey(container, blobName, blockID)] = stagingName
	c.mu.Unlock()
	return CRC64NVMEAzureBase64(data), nil
}

func (c *Client) CommitBlockList(ctx context.Context, container, blobName string, blockIDs []string, contentType string) error {
	_ = c.base.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "blob.PutBlockList", Table: container})
	if len(blockIDs) == 0 {
		_, _, err := c.UploadBlockBlob(ctx, container, blobName, nil, contentType)
		return err
	}
	c.mu.Lock()
	sources := make([]string, 0, len(blockIDs))
	for _, bid := range blockIDs {
		sname, ok := c.staged[stageKey(container, blobName, bid)]
		if !ok || sname == "" {
			c.mu.Unlock()
			return fmt.Errorf("%w: block %q not staged", ErrInvalidBlockList, bid)
		}
		sources = append(sources, sname)
	}
	c.mu.Unlock()

	if err := c.composeTree(ctx, container, blobName, sources, contentType); err != nil {
		return err
	}

	bkt := c.base.Native().Bucket(container)
	seen := make(map[string]struct{}, len(sources))
	for _, sname := range sources {
		if _, dup := seen[sname]; dup {
			continue
		}
		seen[sname] = struct{}{}
		_ = bkt.Object(sname).Delete(ctx)
	}
	c.mu.Lock()
	for _, bid := range blockIDs {
		delete(c.staged, stageKey(container, blobName, bid))
	}
	c.mu.Unlock()
	return nil
}

func (c *Client) UploadPages(ctx context.Context, container, blobName string, data []byte, offset int64) error {
	if err := c.ValidatePageRange(offset, int64(len(data))); err != nil {
		return err
	}
	_ = c.base.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "blob.PutPage", Table: container})
	return nil
}

func (c *Client) SetStandardBlobTier(ctx context.Context, container, blobName, tier string) error {
	var sc string
	switch strings.ToLower(strings.TrimSpace(tier)) {
	case "hot":
		sc = "STANDARD"
	case "cool":
		sc = "NEARLINE"
	case "cold":
		sc = "COLDLINE"
	case "archive":
		sc = "ARCHIVE"
	default:
		return fmt.Errorf("%w: %q", ErrInvalidTier, tier)
	}
	_ = c.base.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "blob.SetBlobTier", Table: container})
	obj := c.base.Native().Bucket(container).Object(blobName)
	copier := obj.CopierFrom(obj)
	copier.StorageClass = sc
	if _, err := copier.Run(ctx); err != nil {
		return MapError(err, true)
	}
	return nil
}

func (c *Client) ValidatePageRange(offset, length int64) error {
	if offset < 0 || length <= 0 || offset%512 != 0 || length%512 != 0 {
		return ErrInvalidPageRange
	}
	return nil
}

// ComposeTree performs a 32-ary balanced GCS compose tree for >32 staged block objects.
func (c *Client) ComposeTree(ctx context.Context, container, destBlob string, sourceNames []string) error {
	return c.composeTree(ctx, container, destBlob, sourceNames, "")
}

func (c *Client) composeTree(ctx context.Context, container, destBlob string, sourceNames []string, contentType string) error {
	if len(sourceNames) == 0 {
		return errors.New("azblob: empty block list")
	}
	bkt := c.base.Native().Bucket(container)
	layer := append([]string(nil), sourceNames...)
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
			tmpName := fmt.Sprintf("%scompose/%s-%d-%d", StagingPrefix, uuid.NewString(), level, i)
			if _, err := bkt.Object(tmpName).ComposerFrom(srcs...).Run(ctx); err != nil {
				return MapError(err, true)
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
	composer := bkt.Object(destBlob).ComposerFrom(finalSrcs...)
	if contentType != "" {
		composer.ContentType = contentType
	}
	_, err := composer.Run(ctx)
	return MapError(err, true)
}

// MapError maps GCS/gRPC errors cleanly without swallowing transient errors as NotFound.
func MapError(err error, blobOp bool) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, storage.ErrBucketNotExist) {
		return ErrContainerNotFound
	}
	if errors.Is(err, storage.ErrObjectNotExist) {
		if blobOp {
			return ErrBlobNotFound
		}
		return ErrContainerNotFound
	}
	var gerr *googleapi.Error
	if errors.As(err, &gerr) {
		switch gerr.Code {
		case 404:
			if blobOp {
				return ErrBlobNotFound
			}
			return ErrContainerNotFound
		case 403:
			return fmt.Errorf("%w: %v", ErrAccessDenied, err)
		case 409:
			return fmt.Errorf("%w: %v", ErrBlobAlreadyExists, err)
		case 412:
			return fmt.Errorf("%w: %v", ErrConditionNotMet, err)
		case http.StatusRequestedRangeNotSatisfiable:
			return fmt.Errorf("%w: %v", ErrInvalidRange, err)
		case 429, 503:
			return fmt.Errorf("%w: %v", ErrServiceBusy, err)
		}
	}
	if st, ok := status.FromError(err); ok {
		switch st.Code() {
		case codes.NotFound:
			if blobOp {
				return ErrBlobNotFound
			}
			return ErrContainerNotFound
		case codes.PermissionDenied:
			return fmt.Errorf("%w: %v", ErrAccessDenied, err)
		case codes.AlreadyExists:
			return fmt.Errorf("%w: %v", ErrBlobAlreadyExists, err)
		case codes.FailedPrecondition:
			return fmt.Errorf("%w: %v", ErrConditionNotMet, err)
		case codes.OutOfRange:
			return fmt.Errorf("%w: %v", ErrInvalidRange, err)
		case codes.Unavailable, codes.ResourceExhausted:
			return fmt.Errorf("%w: %v", ErrServiceBusy, err)
		default:
			return err
		}
	}
	return err
}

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
	ErrInvalidRangeCRC64 = errors.New("azblob: x-ms-range-get-content-crc64 requires range in [1, 4194304] bytes")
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
	mu     sync.Mutex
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
		staged: make(map[string]string),
	}, nil
}

func (c *Client) Native() *storage.Client { return c.base.Native() }

func (c *Client) ForAuditActor(actor core.AuditActor) *Client {
	return &Client{
		base:   c.base.WithBoundAuditActor(actor),
		staged: c.staged,
	}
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
	_ = c.base.AuditHeaders(ctx, core.AuditHeaderOptions{SrcOp: "blob.GetBlob", Table: container})
	r, err := c.base.Native().Bucket(container).Object(blobName).NewReader(ctx)
	if err != nil {
		return nil, MapError(err, true)
	}
	defer r.Close()
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, MapError(err, true)
	}
	return data, nil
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

func (c *Client) ValidatePageRange(offset, length int64) error {
	if offset < 0 || length <= 0 || offset%512 != 0 || length%512 != 0 {
		return ErrInvalidPageRange
	}
	return nil
}

// ComposeTree performs a 32-ary balanced GCS compose tree for >32 staged block objects.
func (c *Client) ComposeTree(ctx context.Context, container, destBlob string, sourceNames []string) error {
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
	_, err := bkt.Object(destBlob).ComposerFrom(finalSrcs...).Run(ctx)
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
		case codes.Unavailable, codes.ResourceExhausted:
			return fmt.Errorf("%w: %v", ErrServiceBusy, err)
		default:
			return err
		}
	}
	return err
}

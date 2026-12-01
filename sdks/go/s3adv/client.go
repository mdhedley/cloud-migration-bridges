package s3adv

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"hash/crc64"
	"io"
	"maps"
	"strconv"
	"strings"

	"cloud.google.com/go/storage"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
	"google.golang.org/api/googleapi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	CRC64NVMEPoly  uint64 = 0x9A6C9329AC4BC9B5
	MinMPUPartSize int64  = 5 * 1024 * 1024
)

var (
	crc32cTable    = crc32.MakeTable(crc32.Castagnoli)
	crc64nvmeTable = crc64.MakeTable(CRC64NVMEPoly)

	ErrNoSuchBucket     = errors.New("s3adv: NoSuchBucket")
	ErrNoSuchKey        = errors.New("s3adv: NoSuchKey")
	ErrInvalidPartOrder = errors.New("s3adv: InvalidPartOrder")
	ErrEntityTooSmall   = errors.New("s3adv: EntityTooSmall")
	ErrSlowDown         = errors.New("s3adv: SlowDown")
	ErrAccessDenied     = errors.New("s3adv: AccessDenied")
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

type Client struct {
	base *core.BridgeClient[*storage.Client]
}

func NewClient(native *storage.Client, opts ...core.ClientOption) (*Client, error) {
	if native == nil {
		return nil, errors.New("s3adv: native storage.Client must not be nil")
	}
	bc, err := core.NewBridgeClient(native, opts...)
	if err != nil {
		return nil, err
	}
	return &Client{base: bc}, nil
}

func (c *Client) Native() *storage.Client { return c.base.Native() }

func (c *Client) ForAuditActor(actor core.AuditActor) *Client {
	return &Client{base: c.base.WithBoundAuditActor(actor)}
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

func (c *Client) ValidateMultipartParts(parts []CompletedPart) error {
	if len(parts) == 0 {
		return errors.New("s3adv: empty multipart upload")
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
		case codes.Unavailable, codes.ResourceExhausted:
			return fmt.Errorf("%w: %v", ErrSlowDown, err)
		default:
			return err
		}
	}
	return err
}

package s3adv

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/mdhedley/gcp-migration-bridges/bridges/internal/gcsstore"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func newTestS3Handler(t *testing.T) *Handler {
	t.Helper()
	store := gcsstore.NewMemoryBackend()
	if _, err := store.CreateBucket(context.Background(), "test-bucket", true); err != nil {
		t.Fatal(err)
	}
	return NewHandler(HandlerOptions{Store: store})
}

func doS3Req(h http.Handler, method, target string, hdrs map[string]string, body []byte) *httptest.ResponseRecorder {
	var r io.Reader
	if body != nil {
		r = bytes.NewReader(body)
	}
	req := httptest.NewRequest(method, target, r)
	req.Host = "127.0.0.1:8090"
	for k, v := range hdrs {
		req.Header.Set(k, v)
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func TestS3ChecksumsUntaggedBucketAndBatchDelete(t *testing.T) {
	h := newTestS3Handler(t)

	// 1. Untagged bucket GetBucketTagging must return 200 <TagSet/>.
	tagRes := doS3Req(h, http.MethodGet, "/test-bucket?tagging", nil, nil)
	if tagRes.Code != http.StatusOK || !strings.Contains(tagRes.Body.String(), "<TagSet>") {
		t.Fatalf("GetBucketTagging untagged = %d body=%s", tagRes.Code, tagRes.Body.String())
	}

	// 2. CRC32C and CRC64NVME BE round-trip.
	vec := []byte("123456789")
	c32c := protocol.ChecksumCRC32CBase64(vec)
	c64 := protocol.ChecksumCRC64NVMEBase64(vec)
	if c64 != "rosUhgp5mIg=" {
		t.Fatalf("CRC64NVME = %q, want rosUhgp5mIg=", c64)
	}

	put := doS3Req(h, http.MethodPut, "/test-bucket/vec.bin", map[string]string{
		"x-amz-sdk-checksum-algorithm": "CRC64NVME",
		"x-amz-checksum-crc64nvme":     c64,
	}, vec)
	if put.Code != http.StatusOK || put.Header().Get("x-amz-checksum-crc64nvme") != c64 {
		t.Fatalf("PutObject CRC64NVME = %d hdr=%v", put.Code, put.Header())
	}

	putC := doS3Req(h, http.MethodPut, "/test-bucket/c32c.bin", map[string]string{
		"x-amz-sdk-checksum-algorithm": "CRC32C",
		"x-amz-checksum-crc32c":        c32c,
	}, vec)
	if putC.Code != http.StatusOK {
		t.Fatalf("PutObject CRC32C = %d", putC.Code)
	}

	// 3. Batch DeleteObjects with missing key stays idempotent.
	delXML := `<Delete><Object><Key>vec.bin</Key></Object><Object><Key>never-existed.bin</Key></Object></Delete>`
	delRes := doS3Req(h, http.MethodPost, "/test-bucket?delete", nil, []byte(delXML))
	if delRes.Code != http.StatusOK || strings.Count(delRes.Body.String(), "<Deleted>") != 2 {
		t.Fatalf("DeleteObjects = %d body=%s", delRes.Code, delRes.Body.String())
	}
}

func TestS3MultipartOrderSmallAndObjectLock(t *testing.T) {
	h := newTestS3Handler(t)

	// 1. COMPLIANCE Object Lock blocks delete even with bypass header.
	until := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
	lockPut := doS3Req(h, http.MethodPut, "/test-bucket/worm.txt", map[string]string{
		"x-amz-object-lock-mode":              "COMPLIANCE",
		"x-amz-object-lock-retain-until-date": until,
	}, []byte("immutable"))
	if lockPut.Code != http.StatusOK {
		t.Fatalf("PutObject locked = %d", lockPut.Code)
	}
	vid := lockPut.Header().Get("x-amz-version-id")
	delLock := doS3Req(h, http.MethodDelete, "/test-bucket/worm.txt?versionId="+vid, map[string]string{
		"x-amz-bypass-governance-retention": "true",
	}, nil)
	if delLock.Code != http.StatusForbidden || !strings.Contains(delLock.Body.String(), "<Code>AccessDenied</Code>") {
		t.Fatalf("Delete COMPLIANCE = %d body=%s", delLock.Code, delLock.Body.String())
	}

	// 2. Multipart InvalidPartOrder & EntityTooSmall.
	initRes := doS3Req(h, http.MethodPost, "/test-bucket/mpu.bin?uploads", nil, nil)
	if initRes.Code != http.StatusOK {
		t.Fatalf("CreateMPU = %d", initRes.Code)
	}
	_, after, _ := strings.Cut(initRes.Body.String(), "<UploadId>")
	uploadID, _, _ := strings.Cut(after, "</UploadId>")

	p1 := doS3Req(h, http.MethodPut, fmt.Sprintf("/test-bucket/mpu.bin?partNumber=1&uploadId=%s", uploadID), nil, bytes.Repeat([]byte("A"), 1024))
	p2 := doS3Req(h, http.MethodPut, fmt.Sprintf("/test-bucket/mpu.bin?partNumber=2&uploadId=%s", uploadID), nil, bytes.Repeat([]byte("B"), 1024))
	e1, e2 := p1.Header().Get("ETag"), p2.Header().Get("ETag")

	revBody := fmt.Sprintf(`<CompleteMultipartUpload><Part><PartNumber>2</PartNumber><ETag>%s</ETag></Part><Part><PartNumber>1</PartNumber><ETag>%s</ETag></Part></CompleteMultipartUpload>`, e2, e1)
	revRes := doS3Req(h, http.MethodPost, "/test-bucket/mpu.bin?uploadId="+uploadID, nil, []byte(revBody))
	if revRes.Code != http.StatusBadRequest || !strings.Contains(revRes.Body.String(), "InvalidPartOrder") {
		t.Fatalf("reversed parts = %d body=%s", revRes.Code, revRes.Body.String())
	}

	smallBody := fmt.Sprintf(`<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>%s</ETag></Part><Part><PartNumber>2</PartNumber><ETag>%s</ETag></Part></CompleteMultipartUpload>`, e1, e2)
	smallRes := doS3Req(h, http.MethodPost, "/test-bucket/mpu.bin?uploadId="+uploadID, nil, []byte(smallBody))
	if smallRes.Code != http.StatusBadRequest || !strings.Contains(smallRes.Body.String(), "EntityTooSmall") {
		t.Fatalf("small parts = %d body=%s", smallRes.Code, smallRes.Body.String())
	}
}

func TestS3UnsignedAWSChunkedTrailer(t *testing.T) {
	h := newTestS3Handler(t)
	payload := []byte("hello-aws-chunked-trailer")
	c32c := protocol.ChecksumCRC32CBase64(payload)
	framed := fmt.Sprintf("%x\r\n%s\r\n0\r\nx-amz-checksum-crc32c:%s\r\n\r\n", len(payload), string(payload), c32c)

	put := doS3Req(h, http.MethodPut, "/test-bucket/chunked.txt", map[string]string{
		"Content-Encoding":             "aws-chunked, gzip",
		"x-amz-content-sha256":         protocol.ContentSHA256StreamingUnsignedTrailer,
		"x-amz-decoded-content-length": fmt.Sprintf("%d", len(payload)),
		"x-amz-trailer":                "x-amz-checksum-crc32c",
		"x-amz-sdk-checksum-algorithm": "CRC32C",
	}, []byte(framed))
	if put.Code != http.StatusOK {
		t.Fatalf("PutObject aws-chunked = %d body=%s", put.Code, put.Body.String())
	}
	get := doS3Req(h, http.MethodGet, "/test-bucket/chunked.txt", map[string]string{"x-amz-checksum-mode": "ENABLED"}, nil)
	if get.Code != http.StatusOK || get.Body.String() != string(payload) {
		t.Fatalf("GetObject decoded = %d body=%q", get.Code, get.Body.String())
	}
	if ce := get.Header().Get("Content-Encoding"); ce != "gzip" {
		t.Fatalf("Content-Encoding = %q, want gzip (aws-chunked stripped)", ce)
	}
}

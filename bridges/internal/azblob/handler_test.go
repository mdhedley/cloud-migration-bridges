package azblob

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/mdhedley/gcp-migration-bridges/bridges/internal/gcsstore"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/auth"
)

func newTestAzHandler(t *testing.T) *Handler {
	t.Helper()
	store := gcsstore.NewMemoryBackend()
	if _, err := store.CreateBucket(context.Background(), "testcontainer", false); err != nil {
		t.Fatal(err)
	}
	deriver, err := auth.NewHMACUDKDeriver(nil)
	if err != nil {
		t.Fatal(err)
	}
	return NewHandler(HandlerOptions{
		Store:       store,
		AccountName: "e2e",
		UDKDeriver:  deriver,
	})
}

func doAzReq(h http.Handler, method, target string, hdrs map[string]string, body []byte) *httptest.ResponseRecorder {
	var r io.Reader
	if body != nil {
		r = bytes.NewReader(body)
	}
	req := httptest.NewRequest(method, target, r)
	req.Host = "127.0.0.1:8089"
	req.Header.Set("x-ms-version", "2026-10-06")
	for k, v := range hdrs {
		req.Header.Set(k, v)
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func TestBlockBlobCRC64AndMultiBlockCompose(t *testing.T) {
	h := newTestAzHandler(t)

	// 1. CRC64-NVME LE golden check
	payload := []byte("hello-gcp-bridge")
	put := doAzReq(h, http.MethodPut, "/e2e/testcontainer/hello.txt", map[string]string{
		"x-ms-blob-type": "BlockBlob",
	}, payload)
	if put.Code != http.StatusCreated {
		t.Fatalf("PutBlob = %d body=%s", put.Code, put.Body.String())
	}
	if got := put.Header().Get("x-ms-content-crc64"); got != "z+QzxxH3fnY=" {
		t.Fatalf("x-ms-content-crc64 = %q, want z+QzxxH3fnY=", got)
	}

	// 2. Stage 35 blocks (>32) & commit BlockList
	var blockIDs []string
	var expected bytes.Buffer
	for i := 0; i < 35; i++ {
		id := base64.StdEncoding.EncodeToString([]byte(fmt.Sprintf("blk-%04d", i)))
		chunk := []byte(fmt.Sprintf("[%02d]", i))
		expected.Write(chunk)
		blockIDs = append(blockIDs, id)
		res := doAzReq(h, http.MethodPut, "/e2e/testcontainer/big.bin?comp=block&blockid="+id, nil, chunk)
		if res.Code != http.StatusCreated {
			t.Fatalf("PutBlock %d = %d body=%s", i, res.Code, res.Body.String())
		}
	}

	var xmlBuf strings.Builder
	xmlBuf.WriteString("<BlockList>")
	for _, id := range blockIDs {
		xmlBuf.WriteString("<Latest>" + id + "</Latest>")
	}
	xmlBuf.WriteString("</BlockList>")
	commit := doAzReq(h, http.MethodPut, "/e2e/testcontainer/big.bin?comp=blocklist", nil, []byte(xmlBuf.String()))
	if commit.Code != http.StatusCreated {
		t.Fatalf("PutBlockList = %d body=%s", commit.Code, commit.Body.String())
	}

	get := doAzReq(h, http.MethodGet, "/e2e/testcontainer/big.bin", nil, nil)
	if get.Code != http.StatusOK || !bytes.Equal(get.Body.Bytes(), expected.Bytes()) {
		t.Fatalf("GetBlob assembled mismatch: code=%d got=%q", get.Code, get.Body.String())
	}

	// 3. ListBlobs must NOT expose _bridge_staging/ blocks.
	list := doAzReq(h, http.MethodGet, "/e2e/testcontainer?restype=container&comp=list", nil, nil)
	if list.Code != http.StatusOK {
		t.Fatalf("ListBlobs = %d", list.Code)
	}
	if strings.Contains(list.Body.String(), gcsstore.StagingPrefix) {
		t.Fatalf("ListBlobs leaked staging prefix: %s", list.Body.String())
	}
}

func TestPageBlobAppendBlobAndLeases(t *testing.T) {
	h := newTestAzHandler(t)

	// PageBlob create + invalid range 416 + valid 512B write + clear + sparse zero-fill read.
	pbCreate := doAzReq(h, http.MethodPut, "/e2e/testcontainer/disk.vhd", map[string]string{
		"x-ms-blob-type":           "PageBlob",
		"x-ms-blob-content-length": "2048",
	}, nil)
	if pbCreate.Code != http.StatusCreated {
		t.Fatalf("PageBlob create = %d", pbCreate.Code)
	}

	badPage := doAzReq(h, http.MethodPut, "/e2e/testcontainer/disk.vhd?comp=page", map[string]string{
		"x-ms-page-write": "update",
		"x-ms-range":      "bytes=0-100",
	}, make([]byte, 101))
	if badPage.Code != http.StatusBadRequest {
		t.Fatalf("unaligned PutPage = %d, want 400", badPage.Code)
	}

	pageData := bytes.Repeat([]byte{'P'}, 512)
	okPage := doAzReq(h, http.MethodPut, "/e2e/testcontainer/disk.vhd?comp=page", map[string]string{
		"x-ms-page-write": "update",
		"x-ms-range":      "bytes=512-1023",
	}, pageData)
	if okPage.Code != http.StatusCreated {
		t.Fatalf("valid PutPage = %d body=%s", okPage.Code, okPage.Body.String())
	}

	ranges := doAzReq(h, http.MethodGet, "/e2e/testcontainer/disk.vhd?comp=pagelist", nil, nil)
	if ranges.Code != http.StatusOK || !strings.Contains(ranges.Body.String(), "<Start>512</Start><End>1023</End>") {
		t.Fatalf("GetPageRanges = %d body=%s", ranges.Code, ranges.Body.String())
	}

	pbGet := doAzReq(h, http.MethodGet, "/e2e/testcontainer/disk.vhd", nil, nil)
	if pbGet.Code != http.StatusOK || len(pbGet.Body.Bytes()) != 2048 {
		t.Fatalf("PageBlob GET size = %d code=%d", pbGet.Body.Len(), pbGet.Code)
	}
	if !bytes.Equal(pbGet.Body.Bytes()[0:512], make([]byte, 512)) || !bytes.Equal(pbGet.Body.Bytes()[512:1024], pageData) {
		t.Fatalf("PageBlob sparse zero-fill mismatch")
	}

	// AppendBlob + condition mismatch + Lease enforcement
	abCreate := doAzReq(h, http.MethodPut, "/e2e/testcontainer/log.txt", map[string]string{
		"x-ms-blob-type": "AppendBlob",
	}, nil)
	if abCreate.Code != http.StatusCreated {
		t.Fatalf("AppendBlob create = %d", abCreate.Code)
	}
	ab1 := doAzReq(h, http.MethodPut, "/e2e/testcontainer/log.txt?comp=appendblock", nil, []byte("line1\n"))
	if ab1.Code != http.StatusCreated || ab1.Header().Get("x-ms-blob-append-offset") != "0" {
		t.Fatalf("AppendBlock 1 = %d offset=%s", ab1.Code, ab1.Header().Get("x-ms-blob-append-offset"))
	}
	abBad := doAzReq(h, http.MethodPut, "/e2e/testcontainer/log.txt?comp=appendblock", map[string]string{
		"x-ms-blob-condition-appendpos": "0",
	}, []byte("line2\n"))
	if abBad.Code != http.StatusPreconditionFailed || abBad.Header().Get("x-ms-error-code") != "AppendPositionConditionNotMet" {
		t.Fatalf("AppendBlock bad pos = %d code=%s", abBad.Code, abBad.Header().Get("x-ms-error-code"))
	}

	// Acquire blob lease -> delete without lease ID -> 412 LeaseIdMissing -> release -> delete 202.
	acq := doAzReq(h, http.MethodPut, "/e2e/testcontainer/log.txt?comp=lease", map[string]string{
		"x-ms-lease-action":   "acquire",
		"x-ms-lease-duration": "30",
	}, nil)
	if acq.Code != http.StatusCreated {
		t.Fatalf("Lease acquire = %d", acq.Code)
	}
	leaseID := acq.Header().Get("x-ms-lease-id")
	delDenied := doAzReq(h, http.MethodDelete, "/e2e/testcontainer/log.txt", nil, nil)
	if delDenied.Code != http.StatusPreconditionFailed || delDenied.Header().Get("x-ms-error-code") != "LeaseIdMissing" {
		t.Fatalf("Delete leased blob without ID = %d err=%s", delDenied.Code, delDenied.Header().Get("x-ms-error-code"))
	}
	rel := doAzReq(h, http.MethodPut, "/e2e/testcontainer/log.txt?comp=lease", map[string]string{
		"x-ms-lease-action": "release",
		"x-ms-lease-id":     leaseID,
	}, nil)
	if rel.Code != http.StatusOK {
		t.Fatalf("Lease release = %d", rel.Code)
	}
	delOK := doAzReq(h, http.MethodDelete, "/e2e/testcontainer/log.txt", nil, nil)
	if delOK.Code != http.StatusAccepted {
		t.Fatalf("Delete unleased blob = %d", delOK.Code)
	}
}

func TestSSRFBlockedCopySource(t *testing.T) {
	h := newTestAzHandler(t)
	// Seed a source blob to verify loopback rejection happens before local copy resolution.
	if put := doAzReq(h, http.MethodPut, "/e2e/testcontainer/src.txt", map[string]string{
		"x-ms-blob-type": "BlockBlob",
	}, []byte("hello")); put.Code != http.StatusCreated {
		t.Fatalf("seed PutBlob = %d", put.Code)
	}

	for _, src := range []string{
		"http://169.254.169.254/computeMetadata/v1/",
		"http://[::1]:8080/e2e/testcontainer/src.txt",
		"http://127.0.0.2/e2e/testcontainer/src.txt",
	} {
		rr := doAzReq(h, http.MethodPut, "/e2e/testcontainer/ssrf.txt", map[string]string{
			"x-ms-copy-source": src,
		}, nil)
		if rr.Code != http.StatusBadRequest || rr.Header().Get("x-ms-error-code") != "InvalidHeaderValue" {
			t.Fatalf("SSRF copy source %q = %d err=%q, want 400 InvalidHeaderValue", src, rr.Code, rr.Header().Get("x-ms-error-code"))
		}
	}
}

func TestAppendBlockAndPutPageRejectOver4MiB(t *testing.T) {
	h := newTestAzHandler(t)
	oversized := make([]byte, 4*1024*1024+512)

	abCreate := doAzReq(h, http.MethodPut, "/e2e/testcontainer/biglog.txt", map[string]string{
		"x-ms-blob-type": "AppendBlob",
	}, nil)
	if abCreate.Code != http.StatusCreated {
		t.Fatalf("AppendBlob create = %d", abCreate.Code)
	}
	abTooBig := doAzReq(h, http.MethodPut, "/e2e/testcontainer/biglog.txt?comp=appendblock", nil, oversized)
	if abTooBig.Code != http.StatusRequestEntityTooLarge || abTooBig.Header().Get("x-ms-error-code") != "RequestBodyTooLarge" {
		t.Fatalf("AppendBlock >4MiB = %d err=%q, want 413 RequestBodyTooLarge", abTooBig.Code, abTooBig.Header().Get("x-ms-error-code"))
	}

	pbCreate := doAzReq(h, http.MethodPut, "/e2e/testcontainer/bigdisk.vhd", map[string]string{
		"x-ms-blob-type":           "PageBlob",
		"x-ms-blob-content-length": fmt.Sprintf("%d", 8*1024*1024),
	}, nil)
	if pbCreate.Code != http.StatusCreated {
		t.Fatalf("PageBlob create = %d", pbCreate.Code)
	}
	pbTooBig := doAzReq(h, http.MethodPut, "/e2e/testcontainer/bigdisk.vhd?comp=page", map[string]string{
		"x-ms-page-write": "update",
		"x-ms-range":      fmt.Sprintf("bytes=0-%d", len(oversized)-1),
	}, oversized)
	if pbTooBig.Code != http.StatusRequestEntityTooLarge || pbTooBig.Header().Get("x-ms-error-code") != "RequestBodyTooLarge" {
		t.Fatalf("PutPage >4MiB = %d err=%q, want 413 RequestBodyTooLarge", pbTooBig.Code, pbTooBig.Header().Get("x-ms-error-code"))
	}
}

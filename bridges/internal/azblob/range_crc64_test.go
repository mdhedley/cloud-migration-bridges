package azblob

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/gcsstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

type failingBodyReader struct {
	prefix []byte
	read   bool
	err    error
}

func (f *failingBodyReader) Read(p []byte) (int, error) {
	if !f.read {
		f.read = true
		n := copy(p, f.prefix)
		return n, nil
	}
	return 0, f.err
}

func (f *failingBodyReader) Close() error { return nil }

type rangeErrorInjectStore struct {
	gcsstore.Backend
	bodyErr error
}

func (s *rangeErrorInjectStore) GetObject(ctx context.Context, in gcsstore.GetObjectInput) (*gcsstore.GetObjectOutput, error) {
	out, err := s.Backend.GetObject(ctx, in)
	if err != nil {
		return nil, err
	}
	if s.bodyErr != nil && out.PartialRange {
		_ = out.Body.Close()
		out.Body = &failingBodyReader{prefix: []byte("partial"), err: s.bodyErr}
	}
	return out, nil
}

func TestRangeGetContentCRC64BoundsAndReadErrorPropagation(t *testing.T) {
	mem := gcsstore.NewMemoryBackend()
	if _, err := mem.CreateBucket(context.Background(), "testcontainer", false); err != nil {
		t.Fatal(err)
	}
	store := &rangeErrorInjectStore{Backend: mem}
	deriver, err := auth.NewHMACUDKDeriver(nil)
	if err != nil {
		t.Fatal(err)
	}
	h := NewHandler(HandlerOptions{
		Store:       store,
		AccountName: "e2e",
		UDKDeriver:  deriver,
	})

	// Seed a blob slightly larger than 4 MiB directly into the in-memory store.
	largeSize := int(MaxRangeCRC64Bytes) + 64
	payload := bytes.Repeat([]byte("A"), largeSize)
	copy(payload[:16], []byte("hello-gcp-bridge"))
	if _, err := mem.PutObject(context.Background(), gcsstore.PutObjectInput{
		Bucket:      "testcontainer",
		Name:        "big.bin",
		Body:        bytes.NewReader(payload),
		ContentType: "application/octet-stream",
	}); err != nil {
		t.Fatalf("PutObject: %v", err)
	}

	// 1. Valid small range with x-ms-range-get-content-crc64: true -> 206 + exact CRC64.
	okRes := doAzReq(h, http.MethodGet, "/e2e/testcontainer/big.bin", map[string]string{
		"x-ms-range":                   "bytes=0-15",
		"x-ms-range-get-content-crc64": "true",
	}, nil)
	if okRes.Code != http.StatusPartialContent {
		t.Fatalf("small range CRC64 status = %d, want 206 (body=%s)", okRes.Code, okRes.Body.String())
	}
	wantCRC := protocol.ChecksumAzureCRC64Base64([]byte("hello-gcp-bridge"))
	if gotCRC := okRes.Header().Get("X-Ms-Content-Crc64"); gotCRC != wantCRC {
		t.Fatalf("X-Ms-Content-Crc64 = %q, want %q", gotCRC, wantCRC)
	}

	// 2. Oversized range (> 4 MiB) with x-ms-range-get-content-crc64: true -> 400 InvalidHeaderValue.
	overRes := doAzReq(h, http.MethodGet, "/e2e/testcontainer/big.bin", map[string]string{
		"x-ms-range":                   "bytes=0-4194304",
		"x-ms-range-get-content-crc64": "true",
	}, nil)
	if overRes.Code != http.StatusBadRequest {
		t.Fatalf("oversized range CRC64 status = %d, want 400 (body=%s)", overRes.Code, overRes.Body.String())
	}
	if overRes.Header().Get("X-Ms-Error-Code") != "InvalidHeaderValue" {
		t.Fatalf("X-Ms-Error-Code = %q, want InvalidHeaderValue", overRes.Header().Get("X-Ms-Error-Code"))
	}

	// 3. Backend read error mid-range MUST propagate as >= 500 error (never 206 with truncated CRC64).
	store.bodyErr = errors.New("simulated GCS stream EOF failure")
	errRes := doAzReq(h, http.MethodGet, "/e2e/testcontainer/big.bin", map[string]string{
		"x-ms-range":                   "bytes=0-15",
		"x-ms-range-get-content-crc64": "true",
	}, nil)
	if errRes.Code < http.StatusInternalServerError {
		t.Fatalf("read error range CRC64 status = %d, want >= 500 (body=%s)", errRes.Code, errRes.Body.String())
	}
}

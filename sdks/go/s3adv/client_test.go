package s3adv

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"cloud.google.com/go/storage"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestS3ChecksumsAWSChunkedAndMPU(t *testing.T) {
	vec := []byte("123456789")
	if got := CRC64NVMES3Base64(vec); got != "rosUhgp5mIg=" {
		t.Fatalf("CRC64NVMES3Base64 = %q, want rosUhgp5mIg=", got)
	}
	c32c := CRC32CBase64(vec)
	framed := fmt.Sprintf("%x\r\n123456789\r\n0\r\nx-amz-checksum-crc32c:%s\r\n\r\n", len(vec), c32c)
	dec, trailers, err := DecodeAWSChunked(strings.NewReader(framed))
	if err != nil || string(dec) != "123456789" || trailers["x-amz-checksum-crc32c"] != c32c {
		t.Fatalf("DecodeAWSChunked mismatch: %q trailers=%v err=%v", string(dec), trailers, err)
	}
	if got := StripAWSChunkedEncoding("aws-chunked, gzip"); got != "gzip" {
		t.Fatalf("StripAWSChunkedEncoding = %q", got)
	}
}

func TestS3ClientActorAndTransientErrors(t *testing.T) {
	native, err := storage.NewClient(context.Background(), option.WithoutAuthentication())
	if err != nil {
		t.Fatal(err)
	}
	defer native.Close()

	c, err := NewClient(native)
	if err != nil {
		t.Fatal(err)
	}
	scoped := c.ForAuditActor(core.AuditActor{Actor: "s3@corp.com"})
	if scoped.Native() != native {
		t.Fatal("Native() mismatch")
	}
	if err := scoped.ValidateMultipartParts([]CompletedPart{{PartNumber: 2, Size: 1024}, {PartNumber: 1, Size: 1024}}); !errors.Is(err, ErrInvalidPartOrder) {
		t.Fatalf("expected ErrInvalidPartOrder, got %v", err)
	}
	if err := scoped.ValidateMultipartParts([]CompletedPart{{PartNumber: 1, Size: 1024}, {PartNumber: 2, Size: 1024}}); !errors.Is(err, ErrEntityTooSmall) {
		t.Fatalf("expected ErrEntityTooSmall, got %v", err)
	}

	// Transient gRPC Unavailable must NOT be swallowed as ErrNoSuchKey.
	mapped := MapError(status.Error(codes.Unavailable, "rate"), true)
	if errors.Is(mapped, ErrNoSuchKey) || !errors.Is(mapped, ErrSlowDown) {
		t.Fatalf("expected ErrSlowDown, got %v", mapped)
	}
}

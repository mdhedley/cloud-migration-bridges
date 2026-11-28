package gcsstore

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"testing"
	"time"
)

func TestMemoryBackendLifecycleAndComposeTree(t *testing.T) {
	ctx := context.Background()
	b := NewMemoryBackend()
	if _, err := b.CreateBucket(ctx, "bkt", true); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}

	// Stage 70 blocks (>32) to exercise 32-ary recursive ComposeTree.
	var sources []ComposeSource
	var expected bytes.Buffer
	for i := 0; i < 70; i++ {
		chunk := []byte(fmt.Sprintf("blk-%03d|", i))
		expected.Write(chunk)
		name := fmt.Sprintf("%spart-%03d", StagingPrefix, i)
		if _, err := b.PutObject(ctx, PutObjectInput{
			Bucket: "bkt",
			Name:   name,
			Body:   bytes.NewReader(chunk),
		}); err != nil {
			t.Fatalf("PutObject %d: %v", i, err)
		}
		sources = append(sources, ComposeSource{Bucket: "bkt", Name: name})
	}

	meta, err := ComposeTree(ctx, b, ComposeInput{
		Bucket:      "bkt",
		DestName:    "assembled.bin",
		Sources:     sources,
		ContentType: "application/octet-stream",
		Tags:        map[string]string{"env": "test"},
	})
	if err != nil {
		t.Fatalf("ComposeTree: %v", err)
	}
	if meta.Size != int64(expected.Len()) {
		t.Fatalf("size = %d, want %d", meta.Size, expected.Len())
	}

	got, err := b.GetObject(ctx, GetObjectInput{Bucket: "bkt", Name: "assembled.bin"})
	if err != nil {
		t.Fatalf("GetObject: %v", err)
	}
	defer got.Body.Close()
	body, err := io.ReadAll(got.Body)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !bytes.Equal(body, expected.Bytes()) {
		t.Fatalf("assembled body mismatch")
	}

	// Staging objects must be hidden from normal listing.
	listed, err := b.ListObjects(ctx, ListObjectsInput{Bucket: "bkt"})
	if err != nil {
		t.Fatalf("ListObjects: %v", err)
	}
	if len(listed.Objects) != 1 || listed.Objects[0].Name != "assembled.bin" {
		t.Fatalf("unexpected listed objects: %+v", listed.Objects)
	}
}

func TestMemoryBackendComplianceLockAndRangeCopy(t *testing.T) {
	ctx := context.Background()
	b := NewMemoryBackend()
	if _, err := b.EnsureBucket(ctx, "worm", true); err != nil {
		t.Fatal(err)
	}
	putMeta, err := b.PutObject(ctx, PutObjectInput{
		Bucket: "worm",
		Name:   "doc.txt",
		Body:   bytes.NewReader([]byte("0123456789abcdef")),
		Retention: &ObjectRetention{
			Mode:        RetentionCompliance,
			RetainUntil: time.Now().Add(time.Hour),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.DeleteObject(ctx, DeleteObjectInput{
		Bucket:           "worm",
		Name:             "doc.txt",
		VersionID:        putMeta.VersionID,
		BypassGovernance: true,
	}); err != ErrAccessDenied {
		t.Fatalf("expected ErrAccessDenied on COMPLIANCE delete, got %v", err)
	}
	if _, err := b.CopyObject(ctx, CopyObjectInput{
		SrcBucket:     "worm",
		SrcName:       "doc.txt",
		DstBucket:     "worm",
		DstName:       "slice.txt",
		HasSrcRange:   true,
		SrcRangeStart: 4,
		SrcRangeEnd:   9,
	}); err != nil {
		t.Fatal(err)
	}
	sliceOut, err := b.GetObject(ctx, GetObjectInput{Bucket: "worm", Name: "slice.txt"})
	if err != nil {
		t.Fatal(err)
	}
	defer sliceOut.Body.Close()
	data, _ := io.ReadAll(sliceOut.Body)
	if string(data) != "456789" {
		t.Fatalf("range copy got %q, want %q", string(data), "456789")
	}
}

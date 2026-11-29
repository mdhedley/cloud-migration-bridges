package gcsstore

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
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

func TestHTTPEmulatorBackendStreamingClientAndControlTimeouts(t *testing.T) {
	hb := NewHTTPEmulatorBackend("http://127.0.0.1:0", "test-proj", nil)
	if hb.client == nil {
		t.Fatal("expected non-nil default HTTP client")
	}
	if hb.client.Timeout != 0 {
		t.Fatalf("default client Timeout = %v, want 0 (unbounded streaming)", hb.client.Timeout)
	}
	tr, ok := hb.client.Transport.(*http.Transport)
	if !ok || tr == nil {
		t.Fatalf("default client Transport = %T, want *http.Transport", hb.client.Transport)
	}
	if tr.DialContext == nil {
		t.Fatal("expected non-nil Transport.DialContext")
	}
	if tr.TLSHandshakeTimeout <= 0 {
		t.Fatalf("expected TLSHandshakeTimeout > 0, got %v", tr.TLSHandshakeTimeout)
	}
	if tr.ResponseHeaderTimeout <= 0 {
		t.Fatalf("expected ResponseHeaderTimeout > 0, got %v", tr.ResponseHeaderTimeout)
	}

	// withControlTimeout attaches a deadline to unbounded contexts and preserves caller deadlines.
	boundedCtx, cancelBounded := withControlTimeout(context.Background())
	defer cancelBounded()
	dl, hasDL := boundedCtx.Deadline()
	if !hasDL || time.Until(dl) <= 0 || time.Until(dl) > defaultControlTimeout+time.Second {
		t.Fatalf("withControlTimeout(Background) deadline = (%v, %v), want ~%v", dl, hasDL, defaultControlTimeout)
	}

	callerDL := time.Now().Add(5 * time.Second)
	callerCtx, cancelCaller := context.WithDeadline(context.Background(), callerDL)
	defer cancelCaller()
	preservedCtx, cancelPreserved := withControlTimeout(callerCtx)
	defer cancelPreserved()
	gotDL, gotHasDL := preservedCtx.Deadline()
	if !gotHasDL || !gotDL.Equal(callerDL) {
		t.Fatalf("withControlTimeout(callerCtx) deadline = (%v, %v), want (%v, true)", gotDL, gotHasDL, callerDL)
	}

	// Verify NewBackend + PutObject + GetObject round-trip cleanly against a GCS HTTP emulator server.
	var mu sync.Mutex
	buckets := map[string]bool{}
	objects := map[string][]byte{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		switch {
		case p == "/storage/v1/b" && r.Method == http.MethodPost:
			var req struct {
				Name string `json:"name"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			buckets[req.Name] = true
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"name": req.Name, "timeCreated": "2026-01-01T00:00:00Z"})
		case strings.HasPrefix(p, "/upload/storage/v1/b/") && strings.HasSuffix(p, "/o") && r.Method == http.MethodPost:
			bucket := strings.TrimSuffix(strings.TrimPrefix(p, "/upload/storage/v1/b/"), "/o")
			name := r.URL.Query().Get("name")
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			mu.Lock()
			objects[bucket+"/"+name] = body
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         bucket,
				"name":           name,
				"generation":     "1",
				"metageneration": "1",
				"size":           strconv.Itoa(len(body)),
				"contentType":    "application/octet-stream",
			})
		case strings.HasPrefix(p, "/storage/v1/b/") && strings.Contains(p, "/o/") && r.Method == http.MethodPatch:
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{}`))
		case strings.HasPrefix(p, "/storage/v1/b/") && strings.Contains(p, "/o/") && r.Method == http.MethodGet:
			rest := strings.TrimPrefix(p, "/storage/v1/b/")
			parts := strings.SplitN(rest, "/o/", 2)
			bucket, name := parts[0], parts[1]
			mu.Lock()
			data, exists := objects[bucket+"/"+name]
			mu.Unlock()
			if !exists {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if r.URL.Query().Get("alt") == "media" {
				w.Header().Set("Content-Type", "application/octet-stream")
				_, _ = w.Write(data)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         bucket,
				"name":           name,
				"generation":     "1",
				"metageneration": "1",
				"size":           strconv.Itoa(len(data)),
				"contentType":    "application/octet-stream",
			})
		case strings.HasPrefix(p, "/storage/v1/b/") && r.Method == http.MethodGet:
			bucket := strings.TrimPrefix(p, "/storage/v1/b/")
			mu.Lock()
			exists := buckets[bucket]
			mu.Unlock()
			if !exists {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"name": bucket, "timeCreated": "2026-01-01T00:00:00Z"})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	ctx := context.Background()
	b, err := NewBackend(ctx, Config{
		EmulatorEndpoint: srv.URL,
		ProjectID:        "test-proj",
		SeedBuckets:      []string{"stream-bkt"},
	})
	if err != nil {
		t.Fatalf("NewBackend: %v", err)
	}
	httpBackend, ok := b.(*HTTPEmulatorBackend)
	if !ok {
		t.Fatalf("NewBackend returned %T, want *HTTPEmulatorBackend", b)
	}
	if httpBackend.client.Timeout != 0 {
		t.Fatalf("NewBackend client.Timeout = %v, want 0", httpBackend.client.Timeout)
	}

	payload := bytes.Repeat([]byte("stream-payload-"), 1024)
	putMeta, err := b.PutObject(ctx, PutObjectInput{
		Bucket:      "stream-bkt",
		Name:        "large.bin",
		Body:        bytes.NewReader(payload),
		ContentType: "application/octet-stream",
	})
	if err != nil {
		t.Fatalf("PutObject: %v", err)
	}
	if putMeta.Size != int64(len(payload)) {
		t.Fatalf("PutObject size = %d, want %d", putMeta.Size, len(payload))
	}

	got, err := b.GetObject(ctx, GetObjectInput{
		Bucket: "stream-bkt",
		Name:   "large.bin",
	})
	if err != nil {
		t.Fatalf("GetObject: %v", err)
	}
	defer got.Body.Close()
	gotBytes, err := io.ReadAll(got.Body)
	if err != nil {
		t.Fatalf("ReadAll GetObject: %v", err)
	}
	if !bytes.Equal(gotBytes, payload) {
		t.Fatalf("GetObject payload mismatch: got %d bytes, want %d bytes", len(gotBytes), len(payload))
	}
}

package gcsstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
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
			up, err := parseTestUploadRequest(r)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			mu.Lock()
			objects[bucket+"/"+up.name] = up.body
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         bucket,
				"name":           up.name,
				"generation":     "1",
				"metageneration": "1",
				"size":           strconv.Itoa(len(up.body)),
				"contentType":    up.contentType,
				"storageClass":   up.storageClass,
				"metadata":       up.metadata,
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

func TestMemoryBackendWhitespaceKeyStartAfterAndPreconditions(t *testing.T) {
	ctx := context.Background()
	b := NewMemoryBackend()
	now := time.Date(2026, 11, 30, 12, 0, 10, 500_000_000, time.UTC)
	b.clock = func() time.Time { return now }

	if _, err := b.CreateBucket(ctx, "edge", false); err != nil {
		t.Fatal(err)
	}

	// Whitespace-only key must succeed.
	wsMeta, err := b.PutObject(ctx, PutObjectInput{
		Bucket: "edge",
		Name:   "   ",
		Body:   bytes.NewReader([]byte("spaces")),
	})
	if err != nil {
		t.Fatalf("PutObject whitespace key: %v", err)
	}
	if wsMeta.Name != "   " {
		t.Fatalf("whitespace key Name = %q, want %q", wsMeta.Name, "   ")
	}

	// Seed keys for StartAfter + Delimiter testing.
	for _, k := range []string{"a/1.txt", "a/2.txt", "b/1.txt", "c.txt"} {
		if _, err := b.PutObject(ctx, PutObjectInput{
			Bucket: "edge",
			Name:   k,
			Body:   bytes.NewReader([]byte(k)),
		}); err != nil {
			t.Fatal(err)
		}
	}

	listedBeforeA, err := b.ListObjects(ctx, ListObjectsInput{
		Bucket:     "edge",
		Delimiter:  "/",
		StartAfter: "a",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(listedBeforeA.CommonPrefixes) != 2 || listedBeforeA.CommonPrefixes[0] != "a/" || listedBeforeA.CommonPrefixes[1] != "b/" {
		t.Fatalf("StartAfter=a CommonPrefixes = %v, want [a/ b/]", listedBeforeA.CommonPrefixes)
	}
	if len(listedBeforeA.Objects) != 1 || listedBeforeA.Objects[0].Name != "c.txt" {
		t.Fatalf("StartAfter=a Objects = %+v, want [c.txt]", listedBeforeA.Objects)
	}

	for _, sa := range []string{"a/", "a/1.txt", "a/2.txt"} {
		listedPastA, err := b.ListObjects(ctx, ListObjectsInput{
			Bucket:     "edge",
			Delimiter:  "/",
			StartAfter: sa,
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(listedPastA.CommonPrefixes) != 1 || listedPastA.CommonPrefixes[0] != "b/" {
			t.Fatalf("StartAfter=%q CommonPrefixes = %v, want [b/] without a/", sa, listedPastA.CommonPrefixes)
		}
		if len(listedPastA.Objects) != 1 || listedPastA.Objects[0].Name != "c.txt" {
			t.Fatalf("StartAfter=%q Objects = %+v, want [c.txt]", sa, listedPastA.Objects)
		}
	}

	// RFC 9110 multi-ETag and precedence checks.
	meta := wsMeta
	if err := CheckPreconditions(&meta, `"bad", `+meta.ETag, now.Add(-time.Hour).Format(http.TimeFormat), "", "", false); err != nil {
		t.Fatalf("matching If-Match must override failing If-Unmodified-Since: %v", err)
	}
	if err := CheckPreconditions(&meta, `"bad"`, "", meta.ETag, "", false); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("failing If-Match must beat If-None-Match: got %v", err)
	}
	if err := CheckPreconditions(&meta, "", now.Add(-time.Hour).Format(http.TimeFormat), meta.ETag, "", false); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("failing If-Unmodified-Since must beat If-None-Match: got %v", err)
	}
	if err := CheckPreconditions(&meta, "", "", `"other"`, now.Add(time.Hour).Format(http.TimeFormat), false); err != nil {
		t.Fatalf("non-matching If-None-Match must override If-Modified-Since: %v", err)
	}
	// Truncation to seconds: exact Last-Modified second must count as unmodified.
	sameSec := now.UTC().Truncate(time.Second).Format(http.TimeFormat)
	if err := CheckPreconditions(&meta, "", "", "", sameSec, false); !errors.Is(err, ErrNotModified) {
		t.Fatalf("If-Modified-Since at same second = %v, want ErrNotModified", err)
	}

	// RangeError carries TotalSize.
	_, err = b.GetObject(ctx, GetObjectInput{
		Bucket:     "edge",
		Name:       "   ",
		HasRange:   true,
		RangeStart: 999,
		RangeEnd:   1000,
	})
	var re *RangeError
	if !errors.Is(err, ErrInvalidRange) || !errors.As(err, &re) || re.TotalSize != 6 {
		t.Fatalf("out-of-bounds GetObject err = %v, want RangeError(6)", err)
	}
}

func TestHTTPEmulatorBackendListObjectsStagingPaginationAndStartAfter(t *testing.T) {
	objects := map[string]map[string]any{
		"_bridge_staging/01":   {"name": "_bridge_staging/01", "size": "1", "metadata": map[string]string{}},
		"_bridge_staging/02":   {"name": "_bridge_staging/02", "size": "1", "metadata": map[string]string{}},
		"k-01":                 {"name": "k-01", "size": "2", "metadata": map[string]string{"native_custom": "keep"}},
		"_bridge_staging/03":   {"name": "_bridge_staging/03", "size": "1", "metadata": map[string]string{}},
		"k-02":                 {"name": "k-02", "size": "2", "metadata": map[string]string{}},
		"k-03":                 {"name": "k-03", "size": "2", "metadata": map[string]string{}},
		"k-04":                 {"name": "k-04", "size": "2", "metadata": map[string]string{}},
		"_bridge_staging/tail": {"name": "_bridge_staging/tail", "size": "1", "metadata": map[string]string{}},
	}
	orderedKeys := []string{
		"_bridge_staging/01",
		"_bridge_staging/02",
		"_bridge_staging/03",
		"_bridge_staging/tail",
		"k-01",
		"k-02",
		"k-03",
		"k-04",
	}
	sort.Strings(orderedKeys)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		switch {
		case p == "/storage/v1/b/bkt" && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "bkt", "timeCreated": "2026-01-01T00:00:00Z"})
		case p == "/storage/v1/b/bkt/o" && r.Method == http.MethodGet:
			q := r.URL.Query()
			maxRes := 1000
			if raw := q.Get("maxResults"); raw != "" {
				maxRes, _ = strconv.Atoi(raw)
			}
			tok := q.Get("pageToken")
			start := 0
			if tok != "" {
				start, _ = strconv.Atoi(tok)
			}
			var items []map[string]any
			idx := start
			for idx < len(orderedKeys) && len(items) < maxRes {
				items = append(items, objects[orderedKeys[idx]])
				idx++
			}
			nextTok := ""
			if idx < len(orderedKeys) {
				nextTok = strconv.Itoa(idx)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items":         items,
				"prefixes":      []string{"_bridge_staging/"},
				"nextPageToken": nextTok,
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	hb := NewHTTPEmulatorBackend(srv.URL, "test-proj", nil)
	ctx := context.Background()

	// Page 1 with MaxKeys=2: first 4 items in bucket are _bridge_staging/*, so ListObjects must loop
	// and return a FULL page of 2 real objects [k-01, k-02] with IsTruncated=true.
	p1, err := hb.ListObjects(ctx, ListObjectsInput{Bucket: "bkt", MaxKeys: 2})
	if err != nil {
		t.Fatalf("ListObjects p1: %v", err)
	}
	if len(p1.CommonPrefixes) != 0 {
		t.Fatalf("expected _bridge_staging/ filtered from CommonPrefixes, got %v", p1.CommonPrefixes)
	}
	if len(p1.Objects) != 2 || p1.Objects[0].Name != "k-01" || p1.Objects[1].Name != "k-02" || !p1.IsTruncated {
		t.Fatalf("p1 = %+v, want [k-01, k-02] IsTruncated=true", p1)
	}

	// Page 2 with MaxKeys=2: returns [k-03, k-04] with IsTruncated=false (no trailing staging-only truncation).
	p2, err := hb.ListObjects(ctx, ListObjectsInput{Bucket: "bkt", MaxKeys: 2, ContinuationToken: p1.NextToken})
	if err != nil {
		t.Fatalf("ListObjects p2: %v", err)
	}
	if len(p2.Objects) != 2 || p2.Objects[0].Name != "k-03" || p2.Objects[1].Name != "k-04" || p2.IsTruncated {
		t.Fatalf("p2 = %+v, want [k-03, k-04] IsTruncated=false", p2)
	}

	// StartAfter=k-02 returns [k-03, k-04].
	sa, err := hb.ListObjects(ctx, ListObjectsInput{Bucket: "bkt", MaxKeys: 10, StartAfter: "k-02"})
	if err != nil {
		t.Fatalf("ListObjects StartAfter: %v", err)
	}
	if len(sa.Objects) != 2 || sa.Objects[0].Name != "k-03" || sa.Objects[1].Name != "k-04" {
		t.Fatalf("StartAfter = %+v, want [k-03, k-04]", sa.Objects)
	}

	// StartAfter + Delimiter="-" must NOT emit CommonPrefix "k-" when StartAfter=="k-".
	saDelim, err := hb.ListObjects(ctx, ListObjectsInput{Bucket: "bkt", Delimiter: "-", StartAfter: "k-"})
	if err != nil {
		t.Fatalf("ListObjects Delimiter+StartAfter: %v", err)
	}
	if len(saDelim.CommonPrefixes) != 0 || len(saDelim.Objects) != 0 {
		t.Fatalf("Delimiter=-&StartAfter=k- = (%v, %v), want empty (no k- leak)", saDelim.CommonPrefixes, saDelim.Objects)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestLiveGCSSelectionAndADCBearerFallback(t *testing.T) {
	ctx := context.Background()

	// 1. BRIDGE_STORE_DRIVER=memory forces MemoryBackend even when ProjectID is set.
	memB, err := NewBackend(ctx, Config{
		ProjectID:      "live-proj",
		DriverOverride: "memory",
	})
	if err != nil {
		t.Fatalf("NewBackend(memory): %v", err)
	}
	if _, ok := memB.(*MemoryBackend); !ok {
		t.Fatalf("expected *MemoryBackend when DriverOverride=memory, got %T", memB)
	}

	// 2. MOCKGCP_ENDPOINT forces MemoryBackend when STORAGE_EMULATOR_HOST is empty.
	mockB, err := NewBackend(ctx, Config{
		ProjectID:       "live-proj",
		MockGCPEndpoint: "http://127.0.0.1:9099",
	})
	if err != nil {
		t.Fatalf("NewBackend(mockgcp): %v", err)
	}
	if _, ok := mockB.(*MemoryBackend); !ok {
		t.Fatalf("expected *MemoryBackend when MockGCPEndpoint set, got %T", mockB)
	}

	// 3. Live GCS mode targets https://storage.googleapis.com with ADC fallback + skips test-bucket failure.
	var seenAuths []string
	var seenURLs []string
	fakeClient := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			seenAuths = append(seenAuths, r.Header.Get("Authorization"))
			seenURLs = append(seenURLs, r.Method+" "+r.URL.String())
			if r.URL.Path == "/storage/v1/b/test-bucket" {
				return &http.Response{
					StatusCode: http.StatusForbidden,
					Body:       io.NopCloser(strings.NewReader(`{"error":{"code":403}}`)),
					Header:     make(http.Header),
				}, nil
			}
			if r.URL.Path == "/storage/v1/b/provisioned-cohort-bkt" && r.Method == http.MethodGet {
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(strings.NewReader(`{"name":"provisioned-cohort-bkt","timeCreated":"2026-11-30T00:00:00Z"}`)),
					Header:     make(http.Header),
				}, nil
			}
			return &http.Response{
				StatusCode: http.StatusNotFound,
				Body:       io.NopCloser(strings.NewReader(`{}`)),
				Header:     make(http.Header),
			}, nil
		}),
	}

	liveB, err := NewBackend(ctx, Config{
		ProjectID:       "live-proj",
		HTTPClient:      fakeClient,
		TokenProvider:   func(context.Context) (string, error) { return "adc-gcs-tok", nil },
		SeedLockBuckets: []string{"test-bucket", "provisioned-cohort-bkt"},
	})
	if err != nil {
		t.Fatalf("NewBackend(live GCS): %v", err)
	}
	hb, ok := liveB.(*HTTPEmulatorBackend)
	if !ok {
		t.Fatalf("expected *HTTPEmulatorBackend for live GCS, got %T", liveB)
	}
	if hb.baseURL != "https://storage.googleapis.com" || !hb.useADC {
		t.Fatalf("live GCS backend = (baseURL=%q, useADC=%v), want https://storage.googleapis.com, true", hb.baseURL, hb.useADC)
	}

	// Context bearer token overrides ADC token.
	if _, err := hb.HeadBucket(gcpclient.WithBearerToken(ctx, "ctx-gcs-tok"), "provisioned-cohort-bkt"); err != nil {
		t.Fatalf("HeadBucket with ctx token: %v", err)
	}
	if len(seenAuths) < 3 || seenAuths[0] != "Bearer adc-gcs-tok" || seenAuths[len(seenAuths)-1] != "Bearer ctx-gcs-tok" {
		t.Fatalf("unexpected Authorization sequence: %v", seenAuths)
	}
	if !strings.HasPrefix(seenURLs[0], "GET https://storage.googleapis.com/storage/v1/b/") {
		t.Fatalf("unexpected target URL: %v", seenURLs[0])
	}
}

func TestLiveGCSPreSeedTimeoutAndAutoProvisionModes(t *testing.T) {
	ctx := context.Background()

	// 1. Live GCS + AutoProvisionDev=true binds ~5s per-bucket deadline and survives transient timeout/503 with warning.
	for _, tc := range []struct {
		name string
		rt   roundTripFunc
	}{
		{
			name: "transient_deadline_exceeded",
			rt: func(r *http.Request) (*http.Response, error) {
				dl, ok := r.Context().Deadline()
				if !ok {
					return nil, errors.New("expected bounded deadline on live GCS seed request")
				}
				rem := time.Until(dl)
				if rem <= 3*time.Second || rem > 5*time.Second+500*time.Millisecond {
					return nil, fmt.Errorf("unexpected live seed deadline remaining: %v", rem)
				}
				return nil, context.DeadlineExceeded
			},
		},
		{
			name: "transient_503_unavailable",
			rt: func(r *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusServiceUnavailable,
					Body:       io.NopCloser(strings.NewReader(`{"error":{"code":503}}`)),
					Header:     make(http.Header),
				}, nil
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logBuf bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
			b, err := NewBackend(ctx, Config{
				ProjectID:        "live-proj",
				HTTPClient:       &http.Client{Transport: tc.rt},
				TokenProvider:    func(context.Context) (string, error) { return "tok", nil },
				SeedLockBuckets:  []string{"cohort-bkt"},
				AutoProvisionDev: true,
				Logger:           logger,
			})
			if err != nil {
				t.Fatalf("NewBackend(live GCS %s) failed: %v", tc.name, err)
			}
			if _, ok := b.(*HTTPEmulatorBackend); !ok {
				t.Fatalf("expected *HTTPEmulatorBackend, got %T", b)
			}
			if !strings.Contains(logBuf.String(), "transient startup error") {
				t.Fatalf("expected structured warning log, got %q", logBuf.String())
			}
		})
	}

	// 2. Live GCS + AutoProvisionDev=false fails closed on 404 without calling CreateBucket.
	var sawPost bool
	client404 := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodPost {
				sawPost = true
			}
			return &http.Response{
				StatusCode: http.StatusNotFound,
				Body:       io.NopCloser(strings.NewReader(`{}`)),
				Header:     make(http.Header),
			}, nil
		}),
	}
	if _, err := NewBackend(ctx, Config{
		ProjectID:        "live-proj",
		HTTPClient:       client404,
		TokenProvider:    func(context.Context) (string, error) { return "tok", nil },
		SeedBuckets:      []string{"missing-tf-bkt"},
		AutoProvisionDev: false,
	}); !errors.Is(err, ErrBucketNotFound) {
		t.Fatalf("NewBackend(live GCS, AutoProvisionDev=false, 404) err = %v, want ErrBucketNotFound", err)
	}
	if sawPost {
		t.Fatal("AutoProvisionDev=false must not invoke CreateBucket (POST)")
	}

	// 3. Live GCS + AutoProvisionDev=false still survives transient 503 when Terraform owns the bucket.
	var logBufRO bytes.Buffer
	client503 := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Body:       io.NopCloser(strings.NewReader(`{}`)),
				Header:     make(http.Header),
			}, nil
		}),
	}
	if _, err := NewBackend(ctx, Config{
		ProjectID:        "live-proj",
		HTTPClient:       client503,
		TokenProvider:    func(context.Context) (string, error) { return "tok", nil },
		SeedBuckets:      []string{"tf-owned-bkt"},
		AutoProvisionDev: false,
		Logger:           slog.New(slog.NewJSONHandler(&logBufRO, nil)),
	}); err != nil {
		t.Fatalf("NewBackend(live GCS, AutoProvisionDev=false, transient 503) err = %v, want nil", err)
	}

	// 4. Emulator mode (isLiveGCS == false) stays strict on 503/network errors.
	if _, err := NewBackend(ctx, Config{
		EmulatorEndpoint: "http://127.0.0.1:9999",
		ProjectID:        "emu-proj",
		HTTPClient:       client503,
		SeedBuckets:      []string{"emu-bkt"},
		AutoProvisionDev: true,
	}); err == nil {
		t.Fatal("expected emulator mode to fail closed on 503")
	}
}

func TestHTTPEmulatorBackendLiveGCSPatchMetadataContract(t *testing.T) {
	type storedObj struct {
		body         []byte
		contentType  string
		storageClass string
		generation   int64
		metagen      int64
		metadata     map[string]string
	}
	var (
		mu          sync.Mutex
		objects     = map[string]*storedObj{}
		patchBodies []map[string]json.RawMessage
		forcedPatch int
		allowRewr   = true
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		switch {
		case p == "/storage/v1/b/bkt" && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "bkt", "timeCreated": "2026-01-01T00:00:00Z"})

		case p == "/upload/storage/v1/b/bkt/o" && r.Method == http.MethodPost:
			up, err := parseTestUploadRequest(r)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			mu.Lock()
			obj := &storedObj{
				body:         up.body,
				contentType:  up.contentType,
				storageClass: up.storageClass,
				generation:   1,
				metagen:      1,
				metadata:     up.metadata,
			}
			objects[up.name] = obj
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "bkt",
				"name":           up.name,
				"generation":     "1",
				"metageneration": "1",
				"size":           strconv.Itoa(len(up.body)),
				"contentType":    up.contentType,
				"storageClass":   up.storageClass,
				"metadata":       up.metadata,
			})

		case strings.HasPrefix(p, "/storage/v1/b/bkt/o/") && strings.Contains(p, "/rewriteTo/b/bkt/o/") && r.Method == http.MethodPost:
			mu.Lock()
			okRewr := allowRewr
			mu.Unlock()
			if !okRewr {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"error":{"code":404,"message":"rewrite not implemented"}}`))
				return
			}
			rest := strings.TrimPrefix(p, "/storage/v1/b/bkt/o/")
			idx := strings.Index(rest, "/rewriteTo/")
			name := rest[:idx]
			var req struct {
				StorageClass string `json:"storageClass"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			obj, exists := objects[name]
			if exists && req.StorageClass != "" {
				obj.storageClass = req.StorageClass
			}
			mu.Unlock()
			if !exists {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"done": true,
				"resource": map[string]any{
					"bucket":       "bkt",
					"name":         name,
					"storageClass": obj.storageClass,
				},
			})

		case strings.HasPrefix(p, "/storage/v1/b/bkt/o/") && r.Method == http.MethodPatch:
			name := strings.TrimPrefix(p, "/storage/v1/b/bkt/o/")
			raw, _ := io.ReadAll(r.Body)
			var top map[string]json.RawMessage
			if err := json.Unmarshal(raw, &top); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":{"code":400,"message":"invalid json"}}`))
				return
			}
			// Simulate live storage.googleapis.com Objects: patch rejecting immutable storageClass.
			if _, hasSC := top["storageClass"]; hasSC {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":{"code":400,"message":"storageClass is immutable on Objects: patch"}}`))
				return
			}
			mu.Lock()
			patchBodies = append(patchBodies, top)
			if forcedPatch != 0 {
				code := forcedPatch
				forcedPatch = 0
				mu.Unlock()
				w.WriteHeader(code)
				_, _ = fmt.Fprintf(w, `{"error":{"code":%d,"message":"injected patch failure %d"}}`, code, code)
				return
			}
			obj, exists := objects[name]
			if !exists {
				mu.Unlock()
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"error":{"code":404,"message":"object not found"}}`))
				return
			}
			if ctRaw, ok := top["contentType"]; ok {
				var ct string
				if err := json.Unmarshal(ctRaw, &ct); err == nil && ct != "" {
					obj.contentType = ct
				}
			}
			// RFC 7396 merge-patch on metadata: null deletes key, string sets key, omitted preserves key.
			if metaRaw, ok := top["metadata"]; ok {
				var mp map[string]json.RawMessage
				if err := json.Unmarshal(metaRaw, &mp); err == nil {
					for k, v := range mp {
						if string(v) == "null" {
							delete(obj.metadata, k)
						} else {
							var sv string
							if err := json.Unmarshal(v, &sv); err == nil {
								obj.metadata[k] = sv
							}
						}
					}
				}
			}
			obj.metagen++
			respObj := map[string]any{
				"bucket":         "bkt",
				"name":           name,
				"generation":     strconv.FormatInt(obj.generation, 10),
				"metageneration": strconv.FormatInt(obj.metagen, 10),
				"size":           strconv.Itoa(len(obj.body)),
				"contentType":    obj.contentType,
				"storageClass":   obj.storageClass,
				"metadata":       obj.metadata,
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(respObj)

		case strings.HasPrefix(p, "/storage/v1/b/bkt/o/") && r.Method == http.MethodGet:
			name := strings.TrimPrefix(p, "/storage/v1/b/bkt/o/")
			mu.Lock()
			obj, exists := objects[name]
			var respObj map[string]any
			if exists {
				respObj = map[string]any{
					"bucket":         "bkt",
					"name":           name,
					"generation":     strconv.FormatInt(obj.generation, 10),
					"metageneration": strconv.FormatInt(obj.metagen, 10),
					"size":           strconv.Itoa(len(obj.body)),
					"contentType":    obj.contentType,
					"storageClass":   obj.storageClass,
					"metadata":       obj.metadata,
				}
			}
			mu.Unlock()
			if !exists {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(respObj)

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	hb := NewHTTPEmulatorBackend(srv.URL, "test-proj", nil)
	ctx := context.Background()

	// 1. PutObject with StorageClass=STANDARD, custom metadata, and tags persists metadata without sending storageClass in PATCH.
	_, err := hb.PutObject(ctx, PutObjectInput{
		Bucket:       "bkt",
		Name:         "ckpt",
		Body:         strings.NewReader("payload"),
		ContentType:  "application/octet-stream",
		StorageClass: "STANDARD",
		Metadata: map[string]string{
			"offset": "10",
			"keep":   "yes",
			"dropme": "bye",
		},
		Tags: map[string]string{
			"env":    "prod",
			"oldtag": "remove",
		},
	})
	if err != nil {
		t.Fatalf("PutObject: %v", err)
	}
	head1, err := hb.HeadObject(ctx, "bkt", "ckpt", "")
	if err != nil {
		t.Fatalf("HeadObject after PutObject: %v", err)
	}
	if head1.Metadata["offset"] != "10" || head1.Metadata["keep"] != "yes" || head1.Metadata["dropme"] != "bye" {
		t.Fatalf("HeadObject metadata = %+v", head1.Metadata)
	}
	if head1.Tags["env"] != "prod" || head1.Tags["oldtag"] != "remove" {
		t.Fatalf("HeadObject tags = %+v", head1.Tags)
	}

	// 2. UpdateObject with ReplaceMetadata=true deletes removed key via RFC 7396 null while preserving kept keys and tags.
	_, err = hb.UpdateObject(ctx, UpdateObjectInput{
		Bucket:          "bkt",
		Name:            "ckpt",
		ReplaceMetadata: true,
		Metadata: map[string]string{
			"offset":         "42",
			"keep":           "yes",
			"sequencenumber": "7",
		},
	})
	if err != nil {
		t.Fatalf("UpdateObject ReplaceMetadata: %v", err)
	}
	head2, err := hb.HeadObject(ctx, "bkt", "ckpt", "")
	if err != nil {
		t.Fatalf("HeadObject after UpdateObject: %v", err)
	}
	if head2.Metadata["offset"] != "42" || head2.Metadata["sequencenumber"] != "7" || head2.Metadata["keep"] != "yes" {
		t.Fatalf("updated metadata = %+v", head2.Metadata)
	}
	if _, exists := head2.Metadata["dropme"]; exists {
		t.Fatalf("expected dropme to be deleted via null tombstone, got %+v", head2.Metadata)
	}
	if head2.Tags["env"] != "prod" || head2.Tags["oldtag"] != "remove" {
		t.Fatalf("tags unintentionally modified on ReplaceMetadata: %+v", head2.Tags)
	}

	// Verify last PATCH payload contained "dropme": null.
	mu.Lock()
	lastPatch := patchBodies[len(patchBodies)-1]
	mu.Unlock()
	var lastMeta map[string]json.RawMessage
	if err := json.Unmarshal(lastPatch["metadata"], &lastMeta); err != nil {
		t.Fatalf("unmarshal lastPatch metadata: %v", err)
	}
	if string(lastMeta["dropme"]) != "null" {
		t.Fatalf("expected dropme=null in PATCH metadata, got %q", string(lastMeta["dropme"]))
	}

	// 3. UpdateObject with ReplaceTags=true deletes removed tag via _bridge_tag_*: null.
	_, err = hb.UpdateObject(ctx, UpdateObjectInput{
		Bucket:      "bkt",
		Name:        "ckpt",
		ReplaceTags: true,
		Tags:        map[string]string{"env": "prod"},
	})
	if err != nil {
		t.Fatalf("UpdateObject ReplaceTags: %v", err)
	}
	head3, err := hb.HeadObject(ctx, "bkt", "ckpt", "")
	if err != nil {
		t.Fatalf("HeadObject after ReplaceTags: %v", err)
	}
	if _, exists := head3.Tags["oldtag"]; exists || head3.Tags["env"] != "prod" {
		t.Fatalf("expected oldtag deleted and env=prod kept, got %+v", head3.Tags)
	}
	if head3.Metadata["offset"] != "42" {
		t.Fatalf("metadata clobbered on ReplaceTags: %+v", head3.Metadata)
	}

	// 4. Error propagation on streaming (>8 MiB non-seekable) PutObject and UpdateObject when PATCH returns non-2xx.
	mu.Lock()
	forcedPatch = http.StatusBadRequest
	mu.Unlock()
	_, err = hb.PutObject(ctx, PutObjectInput{
		Bucket:   "bkt",
		Name:     "err-put",
		Body:     struct{ io.Reader }{bytes.NewReader(make([]byte, multipartUploadBufferLimit+64))},
		Metadata: map[string]string{"a": "b"},
	})
	if err == nil || !strings.Contains(err.Error(), "400") || !strings.Contains(err.Error(), "injected patch failure") {
		t.Fatalf("PutObject PATCH 400 error = %v, want 400 + snippet", err)
	}

	for _, tc := range []struct {
		code int
		want error
	}{
		{http.StatusNotFound, ErrObjectNotFound},
		{http.StatusPreconditionFailed, ErrPreconditionFailed},
		{http.StatusTooManyRequests, ErrTooManyRequests},
	} {
		mu.Lock()
		forcedPatch = tc.code
		mu.Unlock()
		_, uerr := hb.UpdateObject(ctx, UpdateObjectInput{
			Bucket:          "bkt",
			Name:            "ckpt",
			ReplaceMetadata: true,
			Metadata:        map[string]string{"offset": "99"},
		})
		if !errors.Is(uerr, tc.want) {
			t.Fatalf("UpdateObject PATCH %d err = %v, want errors.Is(%v)", tc.code, uerr, tc.want)
		}
	}

	// 5. Non-default StorageClass works both with rewriteTo (live GCS) and without rewriteTo (emulator fallback).
	if _, err := hb.PutObject(ctx, PutObjectInput{
		Bucket:       "bkt",
		Name:         "nearline-live",
		Body:         strings.NewReader("nl"),
		StorageClass: "NEARLINE",
	}); err != nil {
		t.Fatalf("PutObject NEARLINE with rewriteTo: %v", err)
	}
	headNL, err := hb.HeadObject(ctx, "bkt", "nearline-live", "")
	if err != nil || headNL.StorageClass != "NEARLINE" {
		t.Fatalf("HeadObject NEARLINE live = (%+v, %v)", headNL.StorageClass, err)
	}

	mu.Lock()
	allowRewr = false
	mu.Unlock()
	cold := "COLDLINE"
	if _, err := hb.UpdateObject(ctx, UpdateObjectInput{
		Bucket:       "bkt",
		Name:         "ckpt",
		StorageClass: &cold,
	}); err != nil {
		t.Fatalf("UpdateObject COLDLINE without rewriteTo: %v", err)
	}
	headCL, err := hb.HeadObject(ctx, "bkt", "ckpt", "")
	if err != nil || headCL.StorageClass != "COLDLINE" {
		t.Fatalf("HeadObject COLDLINE fallback = (%+v, %v)", headCL.StorageClass, err)
	}
}

func TestHTTPEmulatorBackendRewriteIgnoredStorageClassFallback(t *testing.T) {
	type storedObj struct {
		body         []byte
		contentType  string
		storageClass string
		generation   int64
		metagen      int64
		metadata     map[string]string
	}
	var (
		mu      sync.Mutex
		objects = map[string]*storedObj{}
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		switch {
		case p == "/storage/v1/b/bkt" && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "bkt", "timeCreated": "2026-01-01T00:00:00Z"})

		case p == "/upload/storage/v1/b/bkt/o" && r.Method == http.MethodPost:
			up, err := parseTestUploadRequest(r)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			mu.Lock()
			objects[up.name] = &storedObj{
				body:         up.body,
				contentType:  up.contentType,
				storageClass: "STANDARD", // Simulate fake-gcs-server ignoring storageClass on upload.
				generation:   1,
				metagen:      1,
				metadata:     up.metadata,
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "bkt",
				"name":           up.name,
				"generation":     "1",
				"metageneration": "1",
				"size":           strconv.Itoa(len(up.body)),
				"contentType":    up.contentType,
				"storageClass":   "STANDARD",
				"metadata":       up.metadata,
			})

		case strings.HasPrefix(p, "/storage/v1/b/bkt/o/") && strings.Contains(p, "/rewriteTo/b/bkt/o/") && r.Method == http.MethodPost:
			rest := strings.TrimPrefix(p, "/storage/v1/b/bkt/o/")
			idx := strings.Index(rest, "/rewriteTo/")
			name := rest[:idx]
			mu.Lock()
			obj, exists := objects[name]
			if exists {
				obj.generation++
			}
			mu.Unlock()
			if !exists {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			// Simulate fake-gcs-server:1.52.2 returning 200 OK while ignoring storageClass and leaving STANDARD.
			_ = json.NewEncoder(w).Encode(map[string]any{
				"done":         true,
				"rewriteToken": "",
				"resource": map[string]any{
					"bucket":         "bkt",
					"name":           name,
					"generation":     strconv.FormatInt(obj.generation, 10),
					"metageneration": strconv.FormatInt(obj.metagen, 10),
					"storageClass":   "STANDARD",
				},
			})

		case strings.HasPrefix(p, "/storage/v1/b/bkt/o/") && r.Method == http.MethodPatch:
			name := strings.TrimPrefix(p, "/storage/v1/b/bkt/o/")
			raw, _ := io.ReadAll(r.Body)
			var top map[string]json.RawMessage
			if err := json.Unmarshal(raw, &top); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if _, hasSC := top["storageClass"]; hasSC {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			mu.Lock()
			obj, exists := objects[name]
			if !exists {
				mu.Unlock()
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if metaRaw, ok := top["metadata"]; ok {
				var mp map[string]*string
				if err := json.Unmarshal(metaRaw, &mp); err == nil {
					for k, v := range mp {
						if v == nil {
							delete(obj.metadata, k)
						} else {
							obj.metadata[k] = *v
						}
					}
				}
			}
			obj.metagen++
			respObj := map[string]any{
				"bucket":         "bkt",
				"name":           name,
				"generation":     strconv.FormatInt(obj.generation, 10),
				"metageneration": strconv.FormatInt(obj.metagen, 10),
				"size":           strconv.Itoa(len(obj.body)),
				"contentType":    obj.contentType,
				"storageClass":   obj.storageClass,
				"metadata":       obj.metadata,
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(respObj)

		case strings.HasPrefix(p, "/storage/v1/b/bkt/o/") && r.Method == http.MethodGet:
			name := strings.TrimPrefix(p, "/storage/v1/b/bkt/o/")
			mu.Lock()
			obj, exists := objects[name]
			var respObj map[string]any
			if exists {
				respObj = map[string]any{
					"bucket":         "bkt",
					"name":           name,
					"generation":     strconv.FormatInt(obj.generation, 10),
					"metageneration": strconv.FormatInt(obj.metagen, 10),
					"size":           strconv.Itoa(len(obj.body)),
					"contentType":    obj.contentType,
					"storageClass":   obj.storageClass,
					"metadata":       obj.metadata,
				}
			}
			mu.Unlock()
			if !exists {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(respObj)

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	hb := NewHTTPEmulatorBackend(srv.URL, "test-proj", nil)
	ctx := context.Background()

	if _, err := hb.PutObject(ctx, PutObjectInput{
		Bucket:       "bkt",
		Name:         "tier-obj",
		Body:         strings.NewReader("data"),
		StorageClass: "NEARLINE",
	}); err != nil {
		t.Fatalf("PutObject NEARLINE: %v", err)
	}
	h1, err := hb.HeadObject(ctx, "bkt", "tier-obj", "")
	if err != nil || h1.StorageClass != "NEARLINE" {
		t.Fatalf("HeadObject after PutObject NEARLINE = (%q, %v), want NEARLINE", h1.StorageClass, err)
	}

	cold := "COLDLINE"
	if _, err := hb.UpdateObject(ctx, UpdateObjectInput{
		Bucket:       "bkt",
		Name:         "tier-obj",
		StorageClass: &cold,
	}); err != nil {
		t.Fatalf("UpdateObject COLDLINE: %v", err)
	}
	h2, err := hb.HeadObject(ctx, "bkt", "tier-obj", "")
	if err != nil || h2.StorageClass != "COLDLINE" {
		t.Fatalf("HeadObject after UpdateObject COLDLINE = (%q, %v), want COLDLINE", h2.StorageClass, err)
	}

	std := "STANDARD"
	if _, err := hb.UpdateObject(ctx, UpdateObjectInput{
		Bucket:       "bkt",
		Name:         "tier-obj",
		StorageClass: &std,
	}); err != nil {
		t.Fatalf("UpdateObject STANDARD: %v", err)
	}
	h3, err := hb.HeadObject(ctx, "bkt", "tier-obj", "")
	if err != nil || h3.StorageClass != "STANDARD" {
		t.Fatalf("HeadObject after UpdateObject STANDARD = (%q, %v), want STANDARD", h3.StorageClass, err)
	}
}

type parsedTestUpload struct {
	name         string
	contentType  string
	storageClass string
	metadata     map[string]string
	body         []byte
	isMultipart  bool
}

func parseTestUploadRequest(r *http.Request) (parsedTestUpload, error) {
	q := r.URL.Query()
	rawCT := strings.TrimSpace(r.Header.Get("Content-Type"))
	mediaType, params, err := mime.ParseMediaType(rawCT)
	isMultipart := strings.EqualFold(q.Get("uploadType"), "multipart") ||
		(err == nil && strings.HasPrefix(strings.ToLower(mediaType), "multipart/"))

	if isMultipart {
		boundary := strings.TrimSpace(params["boundary"])
		if err != nil || boundary == "" {
			return parsedTestUpload{}, fmt.Errorf("missing multipart boundary in %q", rawCT)
		}
		mr := multipart.NewReader(r.Body, boundary)
		p1, err := mr.NextPart()
		if err != nil {
			return parsedTestUpload{}, fmt.Errorf("next part 1: %w", err)
		}
		var metaPart struct {
			Name         string            `json:"name"`
			ContentType  string            `json:"contentType"`
			StorageClass string            `json:"storageClass"`
			Metadata     map[string]string `json:"metadata"`
		}
		decErr := json.NewDecoder(p1).Decode(&metaPart)
		_ = p1.Close()
		if decErr != nil {
			return parsedTestUpload{}, fmt.Errorf("decode part 1: %w", decErr)
		}
		p2, err := mr.NextPart()
		if err != nil {
			return parsedTestUpload{}, fmt.Errorf("next part 2: %w", err)
		}
		part2CT := strings.TrimSpace(p2.Header.Get("Content-Type"))
		body, readErr := io.ReadAll(p2)
		_ = p2.Close()
		if readErr != nil {
			return parsedTestUpload{}, fmt.Errorf("read part 2: %w", readErr)
		}
		name := metaPart.Name
		if name == "" {
			name = q.Get("name")
		}
		ct := strings.TrimSpace(metaPart.ContentType)
		if ct == "" {
			ct = part2CT
		}
		if ct == "" {
			ct = "application/octet-stream"
		}
		sc := strings.TrimSpace(metaPart.StorageClass)
		if sc == "" {
			sc = "STANDARD"
		}
		meta := map[string]string{}
		for k, v := range metaPart.Metadata {
			meta[k] = v
		}
		return parsedTestUpload{
			name:         name,
			contentType:  ct,
			storageClass: sc,
			metadata:     meta,
			body:         body,
			isMultipart:  true,
		}, nil
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		return parsedTestUpload{}, err
	}
	ct := rawCT
	if ct == "" {
		ct = "application/octet-stream"
	}
	return parsedTestUpload{
		name:         q.Get("name"),
		contentType:  ct,
		storageClass: "STANDARD",
		metadata:     map[string]string{},
		body:         body,
		isMultipart:  false,
	}, nil
}

func TestHTTPEmulatorBackendMultipartUploadZeroPatchOrRewrite(t *testing.T) {
	type storedObj struct {
		body         []byte
		contentType  string
		storageClass string
		metadata     map[string]string
	}
	var (
		mu             sync.Mutex
		objects        = map[string]*storedObj{}
		uploadCount    atomic.Int64
		patchCount     atomic.Int64
		rewriteCount   atomic.Int64
		lastUploadType string
		lastIfGenMatch string
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		switch {
		case p == "/storage/v1/b/bkt" && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "bkt", "timeCreated": "2026-01-01T00:00:00Z"})

		case p == "/upload/storage/v1/b/bkt/o" && r.Method == http.MethodPost:
			uploadCount.Add(1)
			up, err := parseTestUploadRequest(r)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			mu.Lock()
			lastUploadType = r.URL.Query().Get("uploadType")
			lastIfGenMatch = r.URL.Query().Get("ifGenerationMatch")
			if lastIfGenMatch == "0" {
				if _, exists := objects[up.name]; exists {
					mu.Unlock()
					w.WriteHeader(http.StatusPreconditionFailed)
					_, _ = w.Write([]byte(`{"error":{"code":412,"message":"exists"}}`))
					return
				}
			}
			objects[up.name] = &storedObj{
				body:         up.body,
				contentType:  up.contentType,
				storageClass: up.storageClass,
				metadata:     up.metadata,
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "bkt",
				"name":           up.name,
				"generation":     "1",
				"metageneration": "1",
				"size":           strconv.Itoa(len(up.body)),
				"contentType":    up.contentType,
				"storageClass":   up.storageClass,
				"metadata":       up.metadata,
			})

		case strings.HasPrefix(p, "/storage/v1/b/bkt/o/") && strings.Contains(p, "/rewriteTo/"):
			rewriteCount.Add(1)
			w.WriteHeader(http.StatusInternalServerError)

		case strings.HasPrefix(p, "/storage/v1/b/bkt/o/") && r.Method == http.MethodPatch:
			patchCount.Add(1)
			name := strings.TrimPrefix(p, "/storage/v1/b/bkt/o/")
			var top struct {
				Metadata map[string]*string `json:"metadata"`
			}
			_ = json.NewDecoder(r.Body).Decode(&top)
			mu.Lock()
			obj := objects[name]
			for k, v := range top.Metadata {
				if v != nil {
					obj.metadata[k] = *v
				}
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "bkt",
				"name":           name,
				"generation":     "1",
				"metageneration": "2",
				"size":           strconv.Itoa(len(obj.body)),
				"contentType":    obj.contentType,
				"storageClass":   obj.storageClass,
				"metadata":       obj.metadata,
			})

		case strings.HasPrefix(p, "/storage/v1/b/bkt/o/") && r.Method == http.MethodGet:
			name := strings.TrimPrefix(p, "/storage/v1/b/bkt/o/")
			mu.Lock()
			obj, ok := objects[name]
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "bkt",
				"name":           name,
				"generation":     "1",
				"metageneration": "1",
				"size":           strconv.Itoa(len(obj.body)),
				"contentType":    obj.contentType,
				"storageClass":   obj.storageClass,
				"metadata":       obj.metadata,
			})

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	hb := NewHTTPEmulatorBackend(srv.URL, "test-proj", nil)
	ctx := context.Background()

	// 1. Pre-hash checksum mismatch fails BEFORE issuing any upload POST.
	_, err := hb.PutObject(ctx, PutObjectInput{
		Bucket:            "bkt",
		Name:              "bad-digest.txt",
		Body:              strings.NewReader("hello"),
		ExpectedMD5Base64: "AAAAAAAAAAAAAAAAAAAAAA==",
	})
	if !errors.Is(err, ErrBadDigest) {
		t.Fatalf("PutObject bad digest err = %v, want ErrBadDigest", err)
	}
	if uploadCount.Load() != 0 {
		t.Fatalf("expected 0 upload requests on pre-upload digest mismatch, got %d", uploadCount.Load())
	}

	// Non-seekable <= 8 MiB also fails BEFORE upload on digest mismatch.
	_, err = hb.PutObject(ctx, PutObjectInput{
		Bucket:            "bkt",
		Name:              "bad-digest-unseekable.txt",
		Body:              struct{ io.Reader }{strings.NewReader("hello")},
		ExpectedMD5Base64: "AAAAAAAAAAAAAAAAAAAAAA==",
	})
	if !errors.Is(err, ErrBadDigest) || uploadCount.Load() != 0 {
		t.Fatalf("unseekable <=8MiB bad digest = (%v, uploads=%d), want ErrBadDigest with 0 uploads", err, uploadCount.Load())
	}

	// 2. Seekable PutObject with NEARLINE, user metadata, tags, and IfNoneMatch="*" sends uploadType=multipart + ifGenerationMatch=0, 0 PATCH, 0 rewriteTo.
	meta, err := hb.PutObject(ctx, PutObjectInput{
		Bucket:       "bkt",
		Name:         "dir/item.txt",
		Body:         strings.NewReader("multipart-live-payload"),
		ContentType:  "text/plain",
		StorageClass: "NEARLINE",
		Metadata:     map[string]string{"owner": "team-a"},
		Tags:         map[string]string{"env": "ci"},
		IfNoneMatch:  "*",
	})
	if err != nil {
		t.Fatalf("PutObject multipart: %v", err)
	}
	if meta.StorageClass != "NEARLINE" || meta.ContentType != "text/plain" || meta.Checksums.MD5Base64 == "" {
		t.Fatalf("unexpected PutObject result: %+v", meta)
	}
	if patchCount.Load() != 0 || rewriteCount.Load() != 0 {
		t.Fatalf("expected 0 PATCH and 0 rewriteTo on live-GCS multipart upload, got patch=%d rewrite=%d", patchCount.Load(), rewriteCount.Load())
	}
	mu.Lock()
	gotUpType, gotIGM := lastUploadType, lastIfGenMatch
	stored := objects["dir/item.txt"]
	mu.Unlock()
	if gotUpType != "multipart" || gotIGM != "0" {
		t.Fatalf("upload query = (uploadType=%q, ifGenerationMatch=%q), want (multipart, 0)", gotUpType, gotIGM)
	}
	if stored == nil || string(stored.body) != "multipart-live-payload" || stored.metadata["owner"] != "team-a" || stored.metadata[metaTagPrefix+"env"] != "ci" {
		t.Fatalf("server stored object mismatch: %+v", stored)
	}

	// 3. Non-seekable <= 8 MiB also uses uploadType=multipart with 0 PATCH / 0 rewriteTo.
	_, err = hb.PutObject(ctx, PutObjectInput{
		Bucket:       "bkt",
		Name:         "stream-small.bin",
		Body:         struct{ io.Reader }{bytes.NewReader(bytes.Repeat([]byte("A"), 4096))},
		StorageClass: "COLDLINE",
	})
	if err != nil {
		t.Fatalf("PutObject small non-seekable: %v", err)
	}
	if patchCount.Load() != 0 || rewriteCount.Load() != 0 {
		t.Fatalf("expected 0 PATCH and 0 rewriteTo for small non-seekable, got patch=%d rewrite=%d", patchCount.Load(), rewriteCount.Load())
	}

	// 4. Seekable > 8 MiB still uses uploadType=multipart with 0 PATCH / 0 rewriteTo.
	bigSeekable := bytes.Repeat([]byte("S"), multipartUploadBufferLimit+1024)
	_, err = hb.PutObject(ctx, PutObjectInput{
		Bucket: "bkt",
		Name:   "big-seekable.bin",
		Body:   bytes.NewReader(bigSeekable),
	})
	if err != nil {
		t.Fatalf("PutObject big seekable: %v", err)
	}
	if patchCount.Load() != 0 || rewriteCount.Load() != 0 {
		t.Fatalf("expected 0 PATCH/rewrite for >8MiB seekable, got patch=%d rewrite=%d", patchCount.Load(), rewriteCount.Load())
	}
	mu.Lock()
	gotBig := objects["big-seekable.bin"]
	mu.Unlock()
	if gotBig == nil || !bytes.Equal(gotBig.body, bigSeekable) {
		t.Fatalf("big seekable body mismatch")
	}

	// 5. Non-seekable > 8 MiB falls back to uploadType=media + PATCH.
	bigUnseekable := bytes.Repeat([]byte("U"), multipartUploadBufferLimit+128)
	_, err = hb.PutObject(ctx, PutObjectInput{
		Bucket: "bkt",
		Name:   "big-unseekable.bin",
		Body:   struct{ io.Reader }{bytes.NewReader(bigUnseekable)},
	})
	if err != nil {
		t.Fatalf("PutObject big unseekable: %v", err)
	}
	mu.Lock()
	gotUpTypeBig := lastUploadType
	gotBigU := objects["big-unseekable.bin"]
	mu.Unlock()
	if gotUpTypeBig != "media" || patchCount.Load() != 1 {
		t.Fatalf("big unseekable fallback = (uploadType=%q, patchCount=%d), want (media, 1)", gotUpTypeBig, patchCount.Load())
	}
	if gotBigU == nil || !bytes.Equal(gotBigU.body, bigUnseekable) {
		t.Fatalf("big unseekable body mismatch")
	}

	// 6. IfNoneMatch="*" with BypassPrecondition=false when server rejects 412 (simulate race after HeadObject) maps to ErrPreconditionFailed.
	srv412 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/storage/v1/b/bkt" && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "bkt"})
		case strings.HasPrefix(r.URL.Path, "/storage/v1/b/bkt/o/") && r.Method == http.MethodGet:
			w.WriteHeader(http.StatusNotFound)
		case r.URL.Path == "/upload/storage/v1/b/bkt/o" && r.Method == http.MethodPost:
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = w.Write([]byte(`{"error":{"code":412,"message":"precondition failed"}}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv412.Close()
	hb412 := NewHTTPEmulatorBackend(srv412.URL, "test-proj", nil)
	if _, err := hb412.PutObject(ctx, PutObjectInput{
		Bucket:      "bkt",
		Name:        "race-obj",
		Body:        strings.NewReader("x"),
		IfNoneMatch: "*",
	}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("PutObject 412 err = %v, want ErrPreconditionFailed", err)
	}
}

func TestHTTPEmulatorBackend403MapsToErrAccessDenied(t *testing.T) {
	const errBody = `{"error":{"code":403,"message":"forbidden test"}}`
	var (
		mu              sync.Mutex
		forbidEndpoint  string
		allowBucketHead = true
		allowObjHead    = true
	)
	setForbid := func(ep string) {
		mu.Lock()
		forbidEndpoint = ep
		mu.Unlock()
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		mu.Lock()
		fe := forbidEndpoint
		bh := allowBucketHead
		oh := allowObjHead
		mu.Unlock()

		match := func(name string) bool { return fe == name }

		switch {
		case p == "/storage/v1/b" && r.Method == http.MethodPost:
			if match("CreateBucket") {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(errBody))
				return
			}
		case p == "/storage/v1/b" && r.Method == http.MethodGet:
			if match("ListBuckets") {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(errBody))
				return
			}
		case p == "/storage/v1/b/bkt" && r.Method == http.MethodGet:
			if match("HeadBucket") || !bh {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(errBody))
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "bkt", "timeCreated": "2026-01-01T00:00:00Z"})
			return
		case p == "/storage/v1/b/bkt" && r.Method == http.MethodDelete:
			if match("DeleteBucket") {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(errBody))
				return
			}
		case p == "/upload/storage/v1/b/bkt/o" && r.Method == http.MethodPost:
			if match("PutObject") {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(errBody))
				return
			}
			up, _ := parseTestUploadRequest(r)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":       "bkt",
				"name":         up.name,
				"generation":   "1",
				"storageClass": "STANDARD",
			})
			return
		case strings.Contains(p, "/rewriteTo/") && r.Method == http.MethodPost:
			if match("Rewrite") {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(errBody))
				return
			}
		case strings.HasSuffix(p, "/compose") && r.Method == http.MethodPost:
			if match("Compose") {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(errBody))
				return
			}
		case p == "/storage/v1/b/bkt/o" && r.Method == http.MethodGet:
			if match("ListObjects") {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(errBody))
				return
			}
		case strings.HasPrefix(p, "/storage/v1/b/bkt/o/") && r.Method == http.MethodGet:
			if r.URL.Query().Get("alt") == "media" {
				if match("GetObject") {
					w.WriteHeader(http.StatusForbidden)
					_, _ = w.Write([]byte(errBody))
					return
				}
			} else if match("HeadObject") || !oh {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(errBody))
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":       "bkt",
				"name":         "obj",
				"generation":   "1",
				"size":         "3",
				"storageClass": "STANDARD",
			})
			return
		case strings.HasPrefix(p, "/storage/v1/b/bkt/o/") && r.Method == http.MethodPatch:
			if match("Patch") {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(errBody))
				return
			}
		case strings.HasPrefix(p, "/storage/v1/b/bkt/o/") && r.Method == http.MethodDelete:
			if match("DeleteObject") {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(errBody))
				return
			}
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	hb := NewHTTPEmulatorBackend(srv.URL, "test-proj", nil)
	ctx := context.Background()

	assert403 := func(op string, err error) {
		t.Helper()
		if !errors.Is(err, ErrAccessDenied) || !strings.Contains(err.Error(), "forbidden test") {
			t.Fatalf("%s 403 err = %v, want ErrAccessDenied with snippet", op, err)
		}
	}

	setForbid("CreateBucket")
	_, err := hb.CreateBucket(ctx, "bkt", false)
	assert403("CreateBucket", err)

	setForbid("HeadBucket")
	_, err = hb.HeadBucket(ctx, "bkt")
	assert403("HeadBucket", err)

	setForbid("DeleteBucket")
	assert403("DeleteBucket", hb.DeleteBucket(ctx, "bkt"))

	setForbid("ListBuckets")
	_, err = hb.ListBuckets(ctx)
	assert403("ListBuckets", err)

	setForbid("PutObject")
	_, err = hb.PutObject(ctx, PutObjectInput{Bucket: "bkt", Name: "obj", Body: strings.NewReader("abc")})
	assert403("PutObject(multipart)", err)

	_, err = hb.PutObject(ctx, PutObjectInput{Bucket: "bkt", Name: "big", Body: struct{ io.Reader }{bytes.NewReader(make([]byte, multipartUploadBufferLimit+16))}})
	assert403("PutObject(media)", err)

	setForbid("Rewrite")
	_, err = hb.PutObject(ctx, PutObjectInput{Bucket: "bkt", Name: "obj", Body: strings.NewReader("abc"), StorageClass: "NEARLINE"})
	assert403("rewriteObjectStorageClass", err)

	setForbid("HeadObject")
	_, err = hb.HeadObject(ctx, "bkt", "obj", "")
	assert403("headObjectRaw", err)

	setForbid("GetObject")
	_, err = hb.GetObject(ctx, GetObjectInput{Bucket: "bkt", Name: "obj"})
	assert403("GetObject", err)

	setForbid("DeleteObject")
	_, err = hb.DeleteObject(ctx, DeleteObjectInput{Bucket: "bkt", Name: "obj"})
	assert403("DeleteObject", err)

	setForbid("Compose")
	_, err = hb.ComposeObjects(ctx, ComposeInput{Bucket: "bkt", DestName: "dst", Sources: []ComposeSource{{Name: "obj"}}})
	assert403("ComposeObjects", err)

	setForbid("ListObjects")
	_, err = hb.ListObjects(ctx, ListObjectsInput{Bucket: "bkt"})
	assert403("listObjectsPage", err)

	setForbid("Patch")
	sc := "STANDARD"
	_, err = hb.UpdateObject(ctx, UpdateObjectInput{Bucket: "bkt", Name: "obj", StorageClass: &sc})
	assert403("patchObjectMetadata", err)
}

func TestIfGenerationMatchZeroWithBypassPrecondition(t *testing.T) {
	ctx := context.Background()

	// 1. MemoryBackend enforces IfGenerationMatchZero even when BypassPrecondition is true.
	mem := NewMemoryBackend()
	if _, err := mem.CreateBucket(ctx, "bkt", false); err != nil {
		t.Fatal(err)
	}
	if _, err := mem.PutObject(ctx, PutObjectInput{
		Bucket:                "bkt",
		Name:                  "only-once.txt",
		Body:                  strings.NewReader("v1"),
		IfGenerationMatchZero: true,
		BypassPrecondition:    true,
	}); err != nil {
		t.Fatalf("MemoryBackend first IfGenerationMatchZero create: %v", err)
	}
	if _, err := mem.PutObject(ctx, PutObjectInput{
		Bucket:                "bkt",
		Name:                  "only-once.txt",
		Body:                  strings.NewReader("v2"),
		IfGenerationMatchZero: true,
		BypassPrecondition:    true,
	}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("MemoryBackend duplicate IfGenerationMatchZero = %v, want ErrPreconditionFailed", err)
	}

	// 2. HTTPEmulatorBackend sends ifGenerationMatch=0 when IfGenerationMatchZero=true & BypassPrecondition=true.
	var (
		mu      sync.Mutex
		queries []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/storage/v1/b/bkt" && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "bkt"})
		case r.URL.Path == "/upload/storage/v1/b/bkt/o" && r.Method == http.MethodPost:
			mu.Lock()
			queries = append(queries, r.URL.RawQuery)
			n := len(queries)
			mu.Unlock()
			if n > 1 {
				w.WriteHeader(http.StatusPreconditionFailed)
				_, _ = w.Write([]byte(`{"error":{"code":412,"message":"exists"}}`))
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"bucket": "bkt", "name": "only-once.txt", "generation": "1"})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	hb := NewHTTPEmulatorBackend(srv.URL, "test-proj", nil)
	if _, err := hb.PutObject(ctx, PutObjectInput{
		Bucket:                "bkt",
		Name:                  "only-once.txt",
		Body:                  strings.NewReader("v1"),
		IfGenerationMatchZero: true,
		BypassPrecondition:    true,
	}); err != nil {
		t.Fatalf("HTTPEmulatorBackend first PutObject: %v", err)
	}
	if _, err := hb.PutObject(ctx, PutObjectInput{
		Bucket:                "bkt",
		Name:                  "only-once.txt",
		Body:                  strings.NewReader("v2"),
		IfGenerationMatchZero: true,
		BypassPrecondition:    true,
	}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("HTTPEmulatorBackend second PutObject = %v, want ErrPreconditionFailed", err)
	}
	mu.Lock()
	gotQueries := append([]string(nil), queries...)
	mu.Unlock()
	if len(gotQueries) != 2 || !strings.Contains(gotQueries[0], "ifGenerationMatch=0") || !strings.Contains(gotQueries[1], "ifGenerationMatch=0") {
		t.Fatalf("expected ifGenerationMatch=0 on both uploads, got %v", gotQueries)
	}
}

func TestComposeIfGenerationMatchZero(t *testing.T) {
	ctx := context.Background()

	// 1. MemoryBackend: ComposeObjects and >32-source ComposeTree enforce IfGenerationMatchZero.
	mem := NewMemoryBackend()
	if _, err := mem.CreateBucket(ctx, "bkt", false); err != nil {
		t.Fatal(err)
	}
	var memSources []ComposeSource
	for i := 0; i < 34; i++ {
		name := fmt.Sprintf("%ssrc-%02d", StagingPrefix, i)
		if _, err := mem.PutObject(ctx, PutObjectInput{
			Bucket: "bkt",
			Name:   name,
			Body:   strings.NewReader("a"),
		}); err != nil {
			t.Fatal(err)
		}
		memSources = append(memSources, ComposeSource{Bucket: "bkt", Name: name})
	}
	if _, err := ComposeTree(ctx, mem, ComposeInput{
		Bucket:                "bkt",
		DestName:              "tree-once.txt",
		Sources:               memSources,
		IfGenerationMatchZero: true,
	}); err != nil {
		t.Fatalf("MemoryBackend ComposeTree first create: %v", err)
	}
	if _, err := ComposeTree(ctx, mem, ComposeInput{
		Bucket:                "bkt",
		DestName:              "tree-once.txt",
		Sources:               memSources[:2],
		IfGenerationMatchZero: true,
	}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("MemoryBackend ComposeObjects duplicate IfGenerationMatchZero = %v, want ErrPreconditionFailed", err)
	}
	gotMem, err := mem.GetObject(ctx, GetObjectInput{Bucket: "bkt", Name: "tree-once.txt"})
	if err != nil {
		t.Fatal(err)
	}
	memBytes, _ := io.ReadAll(gotMem.Body)
	_ = gotMem.Body.Close()
	if len(memBytes) != 34 {
		t.Fatalf("MemoryBackend existing object was modified: len=%d, want 34", len(memBytes))
	}

	// 2. HTTPEmulatorBackend: ComposeTree sends ?ifGenerationMatch=0 ONLY on final dest compose,
	// maps 412 -> ErrPreconditionFailed without fallback, and propagates IfGenerationMatchZero on fallback PutObject.
	type storedObj struct {
		body []byte
	}
	var (
		mu             sync.Mutex
		objects        = map[string]*storedObj{}
		composeCalls   []string
		uploadCalls    []string
		disableCompose bool
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		switch {
		case p == "/storage/v1/b/bkt" && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "bkt"})

		case p == "/upload/storage/v1/b/bkt/o" && r.Method == http.MethodPost:
			up, err := parseTestUploadRequest(r)
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			mu.Lock()
			uploadCalls = append(uploadCalls, up.name+"?"+r.URL.RawQuery)
			_, exists := objects[up.name]
			if r.URL.Query().Get("ifGenerationMatch") == "0" && exists {
				mu.Unlock()
				w.WriteHeader(http.StatusPreconditionFailed)
				_, _ = w.Write([]byte(`{"error":{"code":412,"message":"exists"}}`))
				return
			}
			objects[up.name] = &storedObj{body: up.body}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":       "bkt",
				"name":         up.name,
				"generation":   "1",
				"size":         strconv.Itoa(len(up.body)),
				"storageClass": "STANDARD",
			})

		case strings.HasPrefix(p, "/storage/v1/b/bkt/o/") && strings.HasSuffix(p, "/compose") && r.Method == http.MethodPost:
			dest := strings.TrimSuffix(strings.TrimPrefix(p, "/storage/v1/b/bkt/o/"), "/compose")
			mu.Lock()
			composeCalls = append(composeCalls, dest+"?"+r.URL.RawQuery)
			off := disableCompose
			mu.Unlock()
			if off {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			var req struct {
				SourceObjects []struct {
					Name string `json:"name"`
				} `json:"sourceObjects"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			if r.URL.Query().Get("ifGenerationMatch") == "0" {
				if _, exists := objects[dest]; exists {
					mu.Unlock()
					w.WriteHeader(http.StatusPreconditionFailed)
					_, _ = w.Write([]byte(`{"error":{"code":412,"message":"exists"}}`))
					return
				}
			}
			var buf bytes.Buffer
			for _, s := range req.SourceObjects {
				if obj, ok := objects[s.Name]; ok {
					buf.Write(obj.body)
				}
			}
			objects[dest] = &storedObj{body: buf.Bytes()}
			sizeStr := strconv.Itoa(buf.Len())
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":       "bkt",
				"name":         dest,
				"generation":   "2",
				"size":         sizeStr,
				"storageClass": "STANDARD",
			})

		case strings.HasPrefix(p, "/storage/v1/b/bkt/o/") && r.Method == http.MethodGet:
			name := strings.TrimPrefix(p, "/storage/v1/b/bkt/o/")
			mu.Lock()
			obj, ok := objects[name]
			var data []byte
			if ok {
				data = append([]byte(nil), obj.body...)
			}
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if r.URL.Query().Get("alt") == "media" {
				w.Header().Set("Content-Type", "application/octet-stream")
				_, _ = w.Write(data)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":       "bkt",
				"name":         name,
				"generation":   "2",
				"size":         strconv.Itoa(len(data)),
				"storageClass": "STANDARD",
			})

		case strings.HasPrefix(p, "/storage/v1/b/bkt/o/") && r.Method == http.MethodPatch:
			name := strings.TrimPrefix(p, "/storage/v1/b/bkt/o/")
			_ = json.NewEncoder(w).Encode(map[string]any{"bucket": "bkt", "name": name, "generation": "2", "metageneration": "2"})

		case strings.HasPrefix(p, "/storage/v1/b/bkt/o/") && r.Method == http.MethodDelete:
			name := strings.TrimPrefix(p, "/storage/v1/b/bkt/o/")
			mu.Lock()
			delete(objects, name)
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	hb := NewHTTPEmulatorBackend(srv.URL, "test-proj", nil)
	var httpSources []ComposeSource
	for i := 0; i < 34; i++ {
		name := fmt.Sprintf("%shsrc-%02d", StagingPrefix, i)
		if _, err := hb.PutObject(ctx, PutObjectInput{
			Bucket: "bkt",
			Name:   name,
			Body:   strings.NewReader("b"),
		}); err != nil {
			t.Fatal(err)
		}
		httpSources = append(httpSources, ComposeSource{Bucket: "bkt", Name: name})
	}
	mu.Lock()
	uploadCalls = nil
	composeCalls = nil
	mu.Unlock()

	if _, err := ComposeTree(ctx, hb, ComposeInput{
		Bucket:                "bkt",
		DestName:              "http-tree.txt",
		Sources:               httpSources,
		IfGenerationMatchZero: true,
	}); err != nil {
		t.Fatalf("HTTPEmulatorBackend ComposeTree first create: %v", err)
	}
	mu.Lock()
	calls := append([]string(nil), composeCalls...)
	ups := append([]string(nil), uploadCalls...)
	composeCalls = nil
	uploadCalls = nil
	mu.Unlock()
	if len(ups) != 0 {
		t.Fatalf("expected no fallback uploads on successful compose, got %v", ups)
	}
	if len(calls) != 3 {
		t.Fatalf("expected 3 compose calls (2 intermediate + 1 final), got %v", calls)
	}
	for _, c := range calls[:2] {
		if strings.Contains(c, "ifGenerationMatch=0") {
			t.Fatalf("intermediate compose unexpectedly carried ifGenerationMatch=0: %q", c)
		}
	}
	if calls[2] != "http-tree.txt?ifGenerationMatch=0" {
		t.Fatalf("final compose = %q, want http-tree.txt?ifGenerationMatch=0", calls[2])
	}

	// Duplicate ComposeObjects with IfGenerationMatchZero=true returns ErrPreconditionFailed (and no fallback upload).
	if _, err := hb.ComposeObjects(ctx, ComposeInput{
		Bucket:                "bkt",
		DestName:              "http-tree.txt",
		Sources:               httpSources[:2],
		IfGenerationMatchZero: true,
	}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("HTTPEmulatorBackend ComposeObjects 412 = %v, want ErrPreconditionFailed", err)
	}
	mu.Lock()
	upsAfter412 := append([]string(nil), uploadCalls...)
	mu.Unlock()
	if len(upsAfter412) != 0 {
		t.Fatalf("412 on /compose must not trigger fallback PutObject, got %v", upsAfter412)
	}

	// Fallback PutObject path (e.g. /compose returns 404) propagates IfGenerationMatchZero -> &ifGenerationMatch=0.
	mu.Lock()
	disableCompose = true
	uploadCalls = nil
	mu.Unlock()
	if _, err := hb.ComposeObjects(ctx, ComposeInput{
		Bucket:                "bkt",
		DestName:              "http-tree.txt",
		Sources:               httpSources[:2],
		IfGenerationMatchZero: true,
	}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("ComposeObjects fallback PutObject 412 = %v, want ErrPreconditionFailed", err)
	}
	mu.Lock()
	fbUps := append([]string(nil), uploadCalls...)
	mu.Unlock()
	if len(fbUps) != 1 || !strings.Contains(fbUps[0], "ifGenerationMatch=0") {
		t.Fatalf("expected fallback upload with ifGenerationMatch=0, got %v", fbUps)
	}
}

func TestHTTPEmulatorBackendPatchNullFallbackToPut(t *testing.T) {
	var mu sync.Mutex
	objMeta := map[string]string{
		"_bridge_tag_env":  "prod",
		"_bridge_tag_tier": "gold",
		"owner":            "alice",
	}
	putCalled := false

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		switch {
		case p == "/storage/v1/b/bkt" && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "bkt"})
		case p == "/storage/v1/b/bkt/o/obj" && r.Method == http.MethodGet:
			mu.Lock()
			cp := make(map[string]string, len(objMeta))
			for k, v := range objMeta {
				cp[k] = v
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "bkt",
				"name":           "obj",
				"generation":     "1",
				"metageneration": "1",
				"size":           "3",
				"contentType":    "text/plain",
				"metadata":       cp,
			})
		case p == "/storage/v1/b/bkt/o/obj" && r.Method == http.MethodPatch:
			// Mimic fake-gcs-server: null values in metadata PATCH become "".
			var body struct {
				Metadata map[string]*string `json:"metadata"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			for k, v := range body.Metadata {
				if v == nil {
					objMeta[k] = ""
				} else {
					objMeta[k] = *v
				}
			}
			cp := make(map[string]string, len(objMeta))
			for k, v := range objMeta {
				cp[k] = v
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "bkt",
				"name":           "obj",
				"generation":     "1",
				"metageneration": "2",
				"size":           "3",
				"contentType":    "text/plain",
				"metadata":       cp,
			})
		case p == "/storage/v1/b/bkt/o/obj" && r.Method == http.MethodPut:
			var body struct {
				Metadata map[string]string `json:"metadata"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			putCalled = true
			objMeta = make(map[string]string, len(body.Metadata))
			for k, v := range body.Metadata {
				objMeta[k] = v
			}
			cp := make(map[string]string, len(objMeta))
			for k, v := range objMeta {
				cp[k] = v
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "bkt",
				"name":           "obj",
				"generation":     "1",
				"metageneration": "3",
				"size":           "3",
				"contentType":    "text/plain",
				"metadata":       cp,
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	hb := NewHTTPEmulatorBackend(srv.URL, "test-proj", nil)
	ctx := context.Background()
	if _, err := hb.UpdateObject(ctx, UpdateObjectInput{
		Bucket:      "bkt",
		Name:        "obj",
		ReplaceTags: true,
		Tags:        nil,
	}); err != nil {
		t.Fatalf("UpdateObject ReplaceTags nil: %v", err)
	}
	mu.Lock()
	gotPut := putCalled
	mu.Unlock()
	if !gotPut {
		t.Fatalf("expected PUT fallback when PATCH retained deleted keys as empty strings")
	}
	head, err := hb.HeadObject(ctx, "bkt", "obj", "")
	if err != nil {
		t.Fatalf("HeadObject: %v", err)
	}
	if len(head.Tags) != 0 {
		t.Fatalf("expected 0 tags after DeleteObjectTagging fallback PUT, got %+v", head.Tags)
	}
	if head.Metadata["owner"] != "alice" {
		t.Fatalf("expected owner metadata preserved, got %+v", head.Metadata)
	}
}

func TestHTTPEmulatorBackendPatchNullFallbackToPutPropagatesError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		switch {
		case p == "/storage/v1/b/bkt" && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "bkt"})
		case p == "/storage/v1/b/bkt/o/obj" && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "bkt",
				"name":           "obj",
				"generation":     "1",
				"metageneration": "1",
				"size":           "3",
				"contentType":    "text/plain",
				"metadata": map[string]string{
					"_bridge_tag_env": "prod",
					"owner":           "alice",
				},
			})
		case p == "/storage/v1/b/bkt/o/obj" && r.Method == http.MethodPatch:
			// Retain deleted key as "" to trigger PUT fallback.
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "bkt",
				"name":           "obj",
				"generation":     "1",
				"metageneration": "2",
				"size":           "3",
				"contentType":    "text/plain",
				"metadata": map[string]string{
					"_bridge_tag_env": "",
					"owner":           "alice",
				},
			})
		case p == "/storage/v1/b/bkt/o/obj" && r.Method == http.MethodPut:
			http.Error(w, "put failed on emulator", http.StatusInternalServerError)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	hb := NewHTTPEmulatorBackend(srv.URL, "test-proj", nil)
	_, err := hb.UpdateObject(context.Background(), UpdateObjectInput{
		Bucket:      "bkt",
		Name:        "obj",
		ReplaceTags: true,
		Tags:        nil,
	})
	if err == nil {
		t.Fatalf("expected UpdateObject to propagate PUT fallback 500 error, got nil")
	}
	if !strings.Contains(err.Error(), "put failed on emulator") {
		t.Fatalf("expected PUT fallback error message, got: %v", err)
	}
}

func TestStagingCASAndMetagenerationMatch(t *testing.T) {
	ctx := context.Background()
	mem := NewMemoryBackend()
	if _, err := mem.CreateBucket(ctx, "bkt", false); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	stagingName := StagingPrefix + "leases/b/obj"
	m1, err := mem.PutObject(ctx, PutObjectInput{
		Bucket:                "bkt",
		Name:                  stagingName,
		Body:                  strings.NewReader(""),
		Metadata:              map[string]string{"v": "1"},
		IfGenerationMatchZero: true,
	})
	if err != nil {
		t.Fatalf("first staging IfGenerationMatchZero: %v", err)
	}
	if _, err := mem.PutObject(ctx, PutObjectInput{
		Bucket:                "bkt",
		Name:                  stagingName,
		Body:                  strings.NewReader(""),
		Metadata:              map[string]string{"v": "2"},
		IfGenerationMatchZero: true,
	}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("duplicate staging IfGenerationMatchZero = %v, want ErrPreconditionFailed", err)
	}
	staleMG := m1.Metageneration + 99
	if _, err := mem.UpdateObject(ctx, UpdateObjectInput{
		Bucket:                "bkt",
		Name:                  stagingName,
		ReplaceMetadata:       true,
		Metadata:              map[string]string{"v": "stale"},
		IfMetagenerationMatch: &staleMG,
	}); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("stale UpdateObject IfMetagenerationMatch = %v, want ErrPreconditionFailed", err)
	}
	mg1 := m1.Metageneration
	m2, err := mem.UpdateObject(ctx, UpdateObjectInput{
		Bucket:                "bkt",
		Name:                  stagingName,
		ReplaceMetadata:       true,
		Metadata:              map[string]string{"v": "2"},
		IfMetagenerationMatch: &mg1,
	})
	if err != nil || m2.Metageneration <= mg1 {
		t.Fatalf("matching UpdateObject IfMetagenerationMatch = (%+v, %v)", m2, err)
	}

	// Verify HTTPEmulatorBackend forwards ifGenerationMatch=0 on staging and ifMetagenerationMatch on PATCH.
	var gotGenMatch, gotMetaMatch string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/storage/v1/b/bkt/o/"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "bkt",
				"name":           stagingName,
				"generation":     "1",
				"metageneration": "3",
				"size":           "0",
			})
		case r.Method == http.MethodGet && r.URL.Path == "/storage/v1/b/bkt":
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "bkt"})
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/upload/storage/v1/b/bkt/o"):
			gotGenMatch = r.URL.Query().Get("ifGenerationMatch")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "bkt",
				"name":           stagingName,
				"generation":     "1",
				"metageneration": "1",
				"size":           "0",
			})
		case r.Method == http.MethodPatch && strings.HasPrefix(r.URL.Path, "/storage/v1/b/bkt/o/"):
			gotMetaMatch = r.URL.Query().Get("ifMetagenerationMatch")
			if gotMetaMatch != "3" {
				w.WriteHeader(http.StatusPreconditionFailed)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "bkt",
				"name":           stagingName,
				"generation":     "1",
				"metageneration": "4",
				"size":           "0",
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	hb := NewHTTPEmulatorBackend(srv.URL, "test-proj", nil)
	if _, err := hb.PutObject(ctx, PutObjectInput{
		Bucket:                "bkt",
		Name:                  stagingName,
		Body:                  strings.NewReader(""),
		IfGenerationMatchZero: true,
	}); err != nil {
		t.Fatalf("HTTP staging PutObject: %v", err)
	}
	if gotGenMatch != "0" {
		t.Fatalf("expected ifGenerationMatch=0 query param on staging upload, got %q", gotGenMatch)
	}
	mg3 := int64(3)
	if _, err := hb.UpdateObject(ctx, UpdateObjectInput{
		Bucket:                "bkt",
		Name:                  stagingName,
		ReplaceMetadata:       true,
		Metadata:              map[string]string{"v": "3"},
		IfMetagenerationMatch: &mg3,
	}); err != nil {
		t.Fatalf("HTTP UpdateObject IfMetagenerationMatch: %v", err)
	}
	if gotMetaMatch != "3" {
		t.Fatalf("expected ifMetagenerationMatch=3 query param on PATCH, got %q", gotMetaMatch)
	}
}

func TestComposeSendsDestinationMetadataAtomically(t *testing.T) {
	var gotDestMeta map[string]string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/storage/v1/b/bkt":
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "bkt"})
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/compose"):
			var req struct {
				Destination struct {
					Metadata map[string]string `json:"metadata"`
				} `json:"destination"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			gotDestMeta = req.Destination.Metadata
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "bkt",
				"name":           "dst",
				"generation":     "2",
				"metageneration": "1",
				"size":           "0",
				"contentType":    "application/octet-stream",
			})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/storage/v1/b/bkt/o/dst"):
			if r.URL.Query().Get("alt") == "media" {
				w.WriteHeader(http.StatusOK)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "bkt",
				"name":           "dst",
				"generation":     "2",
				"metageneration": "1",
				"size":           "0",
			})
		case r.Method == http.MethodPatch:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "bkt",
				"name":           "dst",
				"generation":     "2",
				"metageneration": "2",
				"size":           "0",
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	hb := NewHTTPEmulatorBackend(srv.URL, "test-proj", nil)
	if _, err := hb.ComposeObjects(context.Background(), ComposeInput{
		Bucket:   "bkt",
		DestName: "dst",
		Sources:  []ComposeSource{{Bucket: "bkt", Name: "s1"}},
		Metadata: map[string]string{"x-bridge-blob-type": "AppendBlob"},
	}); err != nil {
		t.Fatalf("ComposeObjects: %v", err)
	}
	if gotDestMeta["x-bridge-blob-type"] != "AppendBlob" {
		t.Fatalf("expected destination.metadata x-bridge-blob-type=AppendBlob on compose, got %#v", gotDestMeta)
	}
}

package gcsstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/gcpclient"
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
			name := r.URL.Query().Get("name")
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			ct := r.Header.Get("Content-Type")
			if ct == "" {
				ct = "application/octet-stream"
			}
			mu.Lock()
			obj := &storedObj{
				body:         body,
				contentType:  ct,
				storageClass: "STANDARD",
				generation:   1,
				metagen:      1,
				metadata:     map[string]string{},
			}
			objects[name] = obj
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "bkt",
				"name":           name,
				"generation":     "1",
				"metageneration": "1",
				"size":           strconv.Itoa(len(body)),
				"contentType":    ct,
				"storageClass":   "STANDARD",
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

	// 4. Error propagation on PutObject and UpdateObject when PATCH returns non-2xx.
	mu.Lock()
	forcedPatch = http.StatusBadRequest
	mu.Unlock()
	_, err = hb.PutObject(ctx, PutObjectInput{
		Bucket:   "bkt",
		Name:     "err-put",
		Body:     strings.NewReader("x"),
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
			name := r.URL.Query().Get("name")
			body, _ := io.ReadAll(r.Body)
			ct := r.Header.Get("Content-Type")
			if ct == "" {
				ct = "application/octet-stream"
			}
			mu.Lock()
			objects[name] = &storedObj{
				body:         body,
				contentType:  ct,
				storageClass: "STANDARD",
				generation:   1,
				metagen:      1,
				metadata:     map[string]string{},
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "bkt",
				"name":           name,
				"generation":     "1",
				"metageneration": "1",
				"size":           strconv.Itoa(len(body)),
				"contentType":    ct,
				"storageClass":   "STANDARD",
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

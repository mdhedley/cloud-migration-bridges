package s3adv

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	"cloud.google.com/go/storage"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeS3Obj struct {
	body        []byte
	contentType string
	metadata    map[string]string
	etag        string
}

type fakeS3GCS struct {
	mu           sync.Mutex
	buckets      map[string]map[string]string // bucket -> labels
	objects      map[string]map[string]*fakeS3Obj
	deleteErrors map[string]int
	failCompose  string
	composeCalls int
}

func newFakeS3GCS() *fakeS3GCS {
	return &fakeS3GCS{
		buckets:      map[string]map[string]string{"test-bucket": {}},
		objects:      map[string]map[string]*fakeS3Obj{"test-bucket": {}},
		deleteErrors: map[string]int{},
	}
}

func (f *fakeS3GCS) server() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		w.Header().Set("Content-Type", "application/json")

		switch {
		case strings.HasPrefix(p, "/upload/storage/v1/b/") && strings.HasSuffix(p, "/o") && r.Method == http.MethodPost:
			bkt := strings.TrimSuffix(strings.TrimPrefix(p, "/upload/storage/v1/b/"), "/o")
			f.handleUpload(w, r, bkt)

		case strings.HasPrefix(p, "/storage/v1/b/") && !strings.Contains(strings.TrimPrefix(p, "/storage/v1/b/"), "/"):
			bkt := strings.TrimPrefix(p, "/storage/v1/b/")
			f.mu.Lock()
			labels, ok := f.buckets[bkt]
			f.mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"error":{"code":404,"message":"bucket not found"}}`))
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name":   bkt,
				"labels": labels,
			})

		case strings.HasPrefix(p, "/storage/v1/b/") && strings.HasSuffix(p, "/o") && r.Method == http.MethodGet:
			bkt := strings.TrimSuffix(strings.TrimPrefix(p, "/storage/v1/b/"), "/o")
			f.handleList(w, r, bkt)

		case strings.HasPrefix(p, "/storage/v1/b/") && strings.Contains(p, "/o/"):
			rest := strings.TrimPrefix(p, "/storage/v1/b/")
			bkt, objPart, _ := strings.Cut(rest, "/o/")
			if strings.HasSuffix(objPart, "/compose") && r.Method == http.MethodPost {
				destEsc := strings.TrimSuffix(objPart, "/compose")
				dest, _ := url.PathUnescape(destEsc)
				f.handleCompose(w, r, bkt, dest)
				return
			}
			name, _ := url.PathUnescape(objPart)
			switch r.Method {
			case http.MethodGet:
				f.handleGet(w, r, bkt, name)
			case http.MethodDelete:
				f.handleDelete(w, bkt, name)
			default:
				w.WriteHeader(http.StatusMethodNotAllowed)
			}

		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = fmt.Fprintf(w, `{"error":{"code":404,"message":"unmatched path %s %s"}}`, r.Method, r.URL.String())
		}
	}))
}

func (f *fakeS3GCS) handleUpload(w http.ResponseWriter, r *http.Request, bkt string) {
	name := r.URL.Query().Get("name")
	ct := "application/octet-stream"
	meta := map[string]string{}
	var body []byte

	if r.URL.Query().Get("uploadType") == "multipart" {
		_, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mr := multipart.NewReader(r.Body, params["boundary"])
		metaPart, err := mr.NextPart()
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var doc struct {
			Name        string            `json:"name"`
			ContentType string            `json:"contentType"`
			Metadata    map[string]string `json:"metadata"`
		}
		if err := json.NewDecoder(metaPart).Decode(&doc); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_ = metaPart.Close()
		if doc.Name != "" {
			name = doc.Name
		}
		if doc.ContentType != "" {
			ct = doc.ContentType
		}
		for k, v := range doc.Metadata {
			meta[k] = v
		}
		dataPart, err := mr.NextPart()
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		body, _ = io.ReadAll(dataPart)
		_ = dataPart.Close()
	} else {
		body, _ = io.ReadAll(r.Body)
	}

	f.mu.Lock()
	if _, ok := f.objects[bkt]; !ok {
		f.mu.Unlock()
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":{"code":404,"message":"bucket not found"}}`))
		return
	}
	etag := fmt.Sprintf("etag-%d", len(body))
	f.objects[bkt][name] = &fakeS3Obj{
		body:        body,
		contentType: ct,
		metadata:    meta,
		etag:        etag,
	}
	f.mu.Unlock()

	_ = json.NewEncoder(w).Encode(map[string]any{
		"bucket":      bkt,
		"name":        name,
		"size":        fmt.Sprintf("%d", len(body)),
		"contentType": ct,
		"etag":        etag,
		"metadata":    meta,
	})
}

func (f *fakeS3GCS) handleList(w http.ResponseWriter, r *http.Request, bkt string) {
	prefix := r.URL.Query().Get("prefix")
	delim := r.URL.Query().Get("delimiter")

	f.mu.Lock()
	objs, ok := f.objects[bkt]
	if !ok {
		f.mu.Unlock()
		w.WriteHeader(http.StatusNotFound)
		return
	}
	names := make([]string, 0, len(objs))
	for k := range objs {
		names = append(names, k)
	}
	sort.Strings(names)

	items := []map[string]any{}
	prefixSet := map[string]struct{}{}
	for _, n := range names {
		if prefix != "" && !strings.HasPrefix(n, prefix) {
			continue
		}
		if delim != "" {
			rest := strings.TrimPrefix(n, prefix)
			if idx := strings.Index(rest, delim); idx >= 0 {
				prefixSet[prefix+rest[:idx+len(delim)]] = struct{}{}
				continue
			}
		}
		o := objs[n]
		items = append(items, map[string]any{
			"bucket": bkt,
			"name":   n,
			"size":   fmt.Sprintf("%d", len(o.body)),
			"etag":   o.etag,
		})
	}
	f.mu.Unlock()

	prefixes := make([]string, 0, len(prefixSet))
	for p := range prefixSet {
		prefixes = append(prefixes, p)
	}
	sort.Strings(prefixes)

	_ = json.NewEncoder(w).Encode(map[string]any{
		"items":    items,
		"prefixes": prefixes,
	})
}

func (f *fakeS3GCS) handleGet(w http.ResponseWriter, r *http.Request, bkt, name string) {
	f.mu.Lock()
	objs, bOk := f.objects[bkt]
	var obj *fakeS3Obj
	var ok bool
	if bOk {
		obj, ok = objs[name]
	}
	f.mu.Unlock()
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":{"code":404,"message":"not found"}}`))
		return
	}
	if r.URL.Query().Get("alt") != "media" {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"bucket":      bkt,
			"name":        name,
			"size":        fmt.Sprintf("%d", len(obj.body)),
			"contentType": obj.contentType,
			"etag":        obj.etag,
			"metadata":    obj.metadata,
		})
		return
	}

	data := obj.body
	rng := r.Header.Get("Range")
	if rng != "" {
		spec := strings.TrimPrefix(rng, "bytes=")
		sStr, eStr, _ := strings.Cut(spec, "-")
		total := len(data)
		var start, end int
		if sStr == "" {
			suf, _ := strconv.Atoi(eStr)
			start = total - suf
			if start < 0 {
				start = 0
			}
			end = total - 1
		} else {
			start, _ = strconv.Atoi(sStr)
			if eStr == "" {
				end = total - 1
			} else {
				end, _ = strconv.Atoi(eStr)
				if end >= total {
					end = total - 1
				}
			}
		}
		if start >= total || start > end {
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return
		}
		slice := data[start : end+1]
		w.Header().Set("Content-Type", obj.contentType)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, total))
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(slice)
		return
	}

	w.Header().Set("Content-Type", obj.contentType)
	w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (f *fakeS3GCS) handleDelete(w http.ResponseWriter, bkt, name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if code, fail := f.deleteErrors[name]; fail {
		w.WriteHeader(code)
		_, _ = fmt.Fprintf(w, `{"error":{"code":%d,"message":"injected delete error"}}`, code)
		return
	}
	objs, ok := f.objects[bkt]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":{"code":404,"message":"bucket not found"}}`))
		return
	}
	if _, exists := objs[name]; !exists {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":{"code":404,"message":"not found"}}`))
		return
	}
	delete(objs, name)
	w.WriteHeader(http.StatusNoContent)
}

func (f *fakeS3GCS) handleCompose(w http.ResponseWriter, r *http.Request, bkt, dest string) {
	var req struct {
		SourceObjects []struct {
			Name string `json:"name"`
		} `json:"sourceObjects"`
		Destination struct {
			ContentType string            `json:"contentType"`
			Metadata    map[string]string `json:"metadata"`
		} `json:"destination"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failCompose != "" && f.failCompose == dest {
		w.WriteHeader(http.StatusPreconditionFailed)
		_, _ = w.Write([]byte(`{"error":{"code":412,"message":"compose precondition failed"}}`))
		return
	}
	objs, ok := f.objects[bkt]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	var buf bytes.Buffer
	for _, src := range req.SourceObjects {
		so, exists := objs[src.Name]
		if !exists {
			w.WriteHeader(http.StatusNotFound)
			_, _ = fmt.Fprintf(w, `{"error":{"code":404,"message":"missing source %q"}}`, src.Name)
			return
		}
		buf.Write(so.body)
	}
	f.composeCalls++
	etag := fmt.Sprintf("comp-%d", f.composeCalls)
	objs[dest] = &fakeS3Obj{
		body:        buf.Bytes(),
		contentType: req.Destination.ContentType,
		metadata:    req.Destination.Metadata,
		etag:        etag,
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"bucket": bkt,
		"name":   dest,
		"size":   fmt.Sprintf("%d", buf.Len()),
		"etag":   etag,
	})
}

func newTestS3Client(t *testing.T, srv *httptest.Server) *Client {
	t.Helper()
	native, err := storage.NewClient(
		context.Background(),
		option.WithEndpoint(srv.URL+"/storage/v1/"),
		option.WithoutAuthentication(),
		storage.WithJSONReads(),
	)
	if err != nil {
		t.Fatalf("storage.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = native.Close() })

	c, err := NewClient(native)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return c
}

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

func TestS3ClientActorAndErrorMappings(t *testing.T) {
	native, err := storage.NewClient(context.Background(), option.WithoutAuthentication())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = native.Close() }()

	if _, err := NewClient(nil); err == nil {
		t.Fatal("expected error for nil native client")
	}

	c, err := NewClient(native)
	if err != nil {
		t.Fatal(err)
	}
	scoped := c.ForAuditActor(core.AuditActor{Actor: "s3@corp.com"})
	if scoped.Native() != native {
		t.Fatal("Native() mismatch")
	}
	if err := scoped.ValidateMultipartParts(nil); !errors.Is(err, ErrMalformedXML) {
		t.Fatalf("expected ErrMalformedXML, got %v", err)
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
	if !errors.Is(MapError(&googleapi.Error{Code: 412}, true), ErrPreconditionFailed) {
		t.Fatal("expected ErrPreconditionFailed for HTTP 412")
	}
	if !errors.Is(MapError(status.Error(codes.FailedPrecondition, "cas"), true), ErrPreconditionFailed) {
		t.Fatal("expected ErrPreconditionFailed for gRPC FailedPrecondition")
	}
	if !errors.Is(MapError(&googleapi.Error{Code: 403}, true), ErrAccessDenied) {
		t.Fatal("expected ErrAccessDenied for HTTP 403")
	}
	if !errors.Is(MapError(&googleapi.Error{Code: 404}, false), ErrNoSuchBucket) {
		t.Fatal("expected ErrNoSuchBucket for HTTP 404 bucket op")
	}
	mapped416 := MapError(&googleapi.Error{Code: http.StatusRequestedRangeNotSatisfiable}, true)
	if !errors.Is(mapped416, ErrInvalidRange) {
		t.Fatalf("expected ErrInvalidRange for HTTP 416, got %v", mapped416)
	}
	var leakedGerr *googleapi.Error
	if errors.As(mapped416, &leakedGerr) {
		t.Fatalf("MapError(416) must not leak *googleapi.Error, got %+v", leakedGerr)
	}
	if !errors.Is(MapError(status.Error(codes.OutOfRange, "oob"), true), ErrInvalidRange) {
		t.Fatal("expected ErrInvalidRange for gRPC OutOfRange")
	}
}

func TestS3PutGetRangeDeleteListAndTagging(t *testing.T) {
	fake := newFakeS3GCS()
	fake.buckets["test-bucket"] = map[string]string{"env": "prod", "team": "core"}
	fake.buckets["empty-tags"] = map[string]string{}
	fake.objects["empty-tags"] = map[string]*fakeS3Obj{}
	fake.objects["test-bucket"][StagingPrefix+"internal/tmp.bin"] = &fakeS3Obj{body: []byte("hidden"), etag: "h"}
	fake.deleteErrors["locked.txt"] = http.StatusForbidden

	srv := fake.server()
	defer srv.Close()

	c := newTestS3Client(t, srv).ForAuditActor(core.AuditActor{Actor: "alice@corp.com", Reason: "ga-test"})
	ctx := context.Background()

	payload := []byte("0123456789abcdef")
	crc64Out, err := c.PutObject(ctx, "test-bucket", "logs/a.txt", payload, "")
	if err != nil {
		t.Fatalf("PutObject: %v", err)
	}
	if crc64Out != CRC64NVMES3Base64(payload) {
		t.Fatalf("PutObject checksum = %q", crc64Out)
	}
	if got := fake.objects["test-bucket"]["logs/a.txt"].metadata[core.HeaderGCSAuditActor]; got != "alice@corp.com" {
		t.Fatalf("missing audit actor metadata, got %q", got)
	}

	got, err := c.GetObject(ctx, "test-bucket", "logs/a.txt")
	if err != nil {
		t.Fatalf("GetObject: %v", err)
	}
	if !bytes.Equal(got.Body, payload) || got.ContentLength != int64(len(payload)) || got.ChecksumCRC32 != CRC32Base64(payload) {
		t.Fatalf("GetObject mismatch: %+v", got)
	}

	if _, err := c.GetObject(ctx, "test-bucket", "missing.txt"); !errors.Is(err, ErrNoSuchKey) {
		t.Fatalf("expected ErrNoSuchKey, got %v", err)
	}

	for _, tc := range []struct {
		rng  string
		want string
	}{
		{"bytes=0-3", "0123"},
		{"bytes=12-", "cdef"},
		{"bytes=-4", "cdef"},
		{"bytes=0-0", "0"},
	} {
		out, err := c.GetObjectRange(ctx, "test-bucket", "logs/a.txt", tc.rng)
		if err != nil {
			t.Fatalf("GetObjectRange(%q): %v", tc.rng, err)
		}
		if string(out.Body) != tc.want {
			t.Fatalf("GetObjectRange(%q) = %q, want %q", tc.rng, string(out.Body), tc.want)
		}
	}

	for _, bad := range []string{"", "items=0-3", "bytes=bad", "bytes=abc-def", "bytes=10-5", "bytes=-0", "bytes=0--1", "bytes=-"} {
		if _, err := c.GetObjectRange(ctx, "test-bucket", "logs/a.txt", bad); !errors.Is(err, ErrInvalidRange) {
			t.Fatalf("GetObjectRange(%q) expected ErrInvalidRange, got %v", bad, err)
		}
	}
	if _, err := c.GetObjectRange(ctx, "test-bucket", "logs/a.txt", "bytes=100-"); !errors.Is(err, ErrInvalidRange) {
		t.Fatalf("GetObjectRange out-of-bounds expected ErrInvalidRange, got %v", err)
	}

	tags, err := c.GetBucketTagging(ctx, "test-bucket")
	if err != nil || tags["env"] != "prod" || tags["team"] != "core" {
		t.Fatalf("GetBucketTagging mismatch: %v, err=%v", tags, err)
	}
	emptyTags, err := c.GetBucketTagging(ctx, "empty-tags")
	if err != nil || len(emptyTags) != 0 {
		t.Fatalf("GetBucketTagging empty mismatch: %v, err=%v", emptyTags, err)
	}

	if _, err := c.PutObject(ctx, "test-bucket", "logs/b.txt", []byte("b"), "text/plain"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.PutObject(ctx, "test-bucket", "data/c.bin", []byte("c"), "application/octet-stream"); err != nil {
		t.Fatal(err)
	}

	listAll, err := c.ListObjectsV2(ctx, "test-bucket", ListObjectsV2Options{})
	if err != nil {
		t.Fatalf("ListObjectsV2: %v", err)
	}
	if listAll.KeyCount != 3 || listAll.IsTruncated {
		t.Fatalf("ListObjectsV2 count/trunc mismatch: %+v", listAll)
	}
	for _, item := range listAll.Contents {
		if strings.HasPrefix(item.Key, StagingPrefix) {
			t.Fatalf("ListObjectsV2 leaked staging key %q", item.Key)
		}
	}

	listDelim, err := c.ListObjectsV2(ctx, "test-bucket", ListObjectsV2Options{Delimiter: "/"})
	if err != nil {
		t.Fatalf("ListObjectsV2 delimiter: %v", err)
	}
	if len(listDelim.CommonPrefixes) != 2 {
		t.Fatalf("expected 2 common prefixes, got %v", listDelim.CommonPrefixes)
	}

	listMax, err := c.ListObjectsV2(ctx, "test-bucket", ListObjectsV2Options{Prefix: "logs/", MaxKeys: 1})
	if err != nil || !listMax.IsTruncated || listMax.KeyCount != 1 {
		t.Fatalf("ListObjectsV2 MaxKeys mismatch: %+v err=%v", listMax, err)
	}

	// DeleteObject must be idempotent on 404.
	if err := c.DeleteObject(ctx, "test-bucket", "logs/a.txt"); err != nil {
		t.Fatalf("DeleteObject existing: %v", err)
	}
	if err := c.DeleteObject(ctx, "test-bucket", "logs/a.txt"); err != nil {
		t.Fatalf("DeleteObject missing must be idempotent, got: %v", err)
	}
	if err := c.DeleteObject(ctx, "test-bucket", "locked.txt"); !errors.Is(err, ErrAccessDenied) {
		t.Fatalf("expected ErrAccessDenied, got %v", err)
	}

	delRes, err := c.DeleteObjects(ctx, "test-bucket", []string{"logs/b.txt", "never-existed", "locked.txt"}, false)
	if err != nil {
		t.Fatalf("DeleteObjects: %v", err)
	}
	if len(delRes.Deleted) != 2 || len(delRes.Errors) != 1 || delRes.Errors[0].Code != "AccessDenied" {
		t.Fatalf("DeleteObjects unexpected result: %+v", delRes)
	}

	quietRes, err := c.DeleteObjects(ctx, "test-bucket", []string{"data/c.bin", "never-existed"}, true)
	if err != nil {
		t.Fatalf("DeleteObjects quiet: %v", err)
	}
	if len(quietRes.Deleted) != 0 || len(quietRes.Errors) != 0 {
		t.Fatalf("DeleteObjects quiet unexpected result: %+v", quietRes)
	}
}

func TestS3MultipartUploadComposeTreeAndErrors(t *testing.T) {
	fake := newFakeS3GCS()
	srv := fake.server()
	defer srv.Close()

	c := newTestS3Client(t, srv)
	ctx := context.Background()

	if _, err := c.UploadPart(ctx, "test-bucket", "big.bin", "no-such-upload", 1, []byte("x")); !errors.Is(err, ErrNoSuchUpload) {
		t.Fatalf("expected ErrNoSuchUpload, got %v", err)
	}

	uid, err := c.CreateMultipartUpload(ctx, "test-bucket", "big.bin")
	if err != nil || uid == "" {
		t.Fatalf("CreateMultipartUpload: %v", err)
	}
	if _, err := c.CompleteMultipartUpload(ctx, "test-bucket", "big.bin", uid, nil); !errors.Is(err, ErrMalformedXML) {
		t.Fatalf("expected ErrMalformedXML, got %v", err)
	}

	part5M := bytes.Repeat([]byte("A"), int(MinMPUPartSize))
	const totalParts = 35
	completed := make([]CompletedPart, 0, totalParts)
	for i := 1; i <= totalParts; i++ {
		body := part5M
		if i == totalParts {
			body = []byte("tail-part")
		}
		etag, err := c.UploadPart(ctx, "test-bucket", "big.bin", uid, i, body)
		if err != nil {
			t.Fatalf("UploadPart(%d): %v", i, err)
		}
		completed = append(completed, CompletedPart{PartNumber: i, ETag: etag, Size: int64(len(body))})
	}

	// Out-of-order rejection
	if _, err := c.CompleteMultipartUpload(ctx, "test-bucket", "big.bin", uid, []CompletedPart{completed[1], completed[0]}); !errors.Is(err, ErrInvalidPartOrder) {
		t.Fatalf("expected ErrInvalidPartOrder, got %v", err)
	}
	// Bad ETag rejection
	if _, err := c.CompleteMultipartUpload(ctx, "test-bucket", "big.bin", uid, []CompletedPart{{PartNumber: 1, ETag: `"wrong"`}}); !errors.Is(err, ErrInvalidPart) {
		t.Fatalf("expected ErrInvalidPart, got %v", err)
	}

	// Inject final compose failure to verify defer cleans up intermediate compose objects.
	fake.mu.Lock()
	fake.failCompose = "big.bin"
	fake.mu.Unlock()
	if _, err := c.CompleteMultipartUpload(ctx, "test-bucket", "big.bin", uid, completed); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("expected ErrPreconditionFailed on injected compose failure, got %v", err)
	}
	fake.mu.Lock()
	for name := range fake.objects["test-bucket"] {
		if strings.HasPrefix(name, StagingPrefix+"compose/") {
			fake.mu.Unlock()
			t.Fatalf("intermediate compose object %q leaked after failure", name)
		}
	}
	fake.failCompose = ""
	fake.composeCalls = 0
	fake.mu.Unlock()

	finalETag, err := c.CompleteMultipartUpload(ctx, "test-bucket", "big.bin", uid, completed)
	if err != nil || finalETag == "" {
		t.Fatalf("CompleteMultipartUpload: %v", err)
	}
	if fake.composeCalls < 2 {
		t.Fatalf("expected >= 2 compose calls for 35 parts, got %d", fake.composeCalls)
	}
	got, err := c.GetObject(ctx, "test-bucket", "big.bin")
	if err != nil {
		t.Fatalf("GetObject composed: %v", err)
	}
	wantLen := int64(totalParts-1)*MinMPUPartSize + int64(len("tail-part"))
	if got.ContentLength != wantLen {
		t.Fatalf("composed length = %d, want %d", got.ContentLength, wantLen)
	}
	fake.mu.Lock()
	for name := range fake.objects["test-bucket"] {
		if strings.HasPrefix(name, StagingPrefix) {
			fake.mu.Unlock()
			t.Fatalf("staging object %q leaked after completion", name)
		}
	}
	fake.mu.Unlock()

	// Concurrent ForAuditActor + MPU upload/complete under -race.
	var wg sync.WaitGroup
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			actorClient := c.ForAuditActor(core.AuditActor{Actor: fmt.Sprintf("worker-%d@corp.com", idx)})
			key := fmt.Sprintf("conc-%d.bin", idx)
			id, err := actorClient.CreateMultipartUpload(ctx, "test-bucket", key)
			if err != nil {
				t.Errorf("concurrent CreateMultipartUpload: %v", err)
				return
			}
			et, err := actorClient.UploadPart(ctx, "test-bucket", key, id, 1, []byte("small"))
			if err != nil {
				t.Errorf("concurrent UploadPart: %v", err)
				return
			}
			if _, err := actorClient.CompleteMultipartUpload(ctx, "test-bucket", key, id, []CompletedPart{{PartNumber: 1, ETag: et}}); err != nil {
				t.Errorf("concurrent CompleteMultipartUpload: %v", err)
			}
		}(g)
	}
	wg.Wait()
}

func TestS3GetObjectRangeHTTP416(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		_, _ = w.Write([]byte(`{"error":{"code":416,"message":"Requested range not satisfiable"}}`))
	}))
	defer srv.Close()

	c := newTestS3Client(t, srv)
	_, err := c.GetObjectRange(context.Background(), "test-bucket", "logs/a.txt", "bytes=100-")
	if !errors.Is(err, ErrInvalidRange) {
		t.Fatalf("GetObjectRange(bytes=100-) expected ErrInvalidRange, got %v", err)
	}
	var gerr *googleapi.Error
	if errors.As(err, &gerr) {
		t.Fatalf("GetObjectRange(bytes=100-) must not leak *googleapi.Error, got %+v", gerr)
	}
}

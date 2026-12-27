package azblob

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

type fakeAzObj struct {
	body         []byte
	contentType  string
	storageClass string
	metadata     map[string]string
}

type fakeAzGCS struct {
	mu           sync.Mutex
	buckets      []string
	objects      map[string]map[string]*fakeAzObj
	composeCalls int
	rewriteCalls int
}

func newFakeAzGCS() *fakeAzGCS {
	return &fakeAzGCS{
		buckets: []string{"test-container", "logs-container", "other-container"},
		objects: map[string]map[string]*fakeAzObj{
			"test-container":  {},
			"logs-container":  {},
			"other-container": {},
		},
	}
}

func (f *fakeAzGCS) server() *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		w.Header().Set("Content-Type", "application/json")

		switch {
		case p == "/storage/v1/b" && r.Method == http.MethodGet:
			prefix := r.URL.Query().Get("prefix")
			f.mu.Lock()
			items := []map[string]any{}
			for _, b := range f.buckets {
				if prefix == "" || strings.HasPrefix(b, prefix) {
					items = append(items, map[string]any{"name": b})
				}
			}
			f.mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})

		case strings.HasPrefix(p, "/upload/storage/v1/b/") && strings.HasSuffix(p, "/o") && r.Method == http.MethodPost:
			bkt := strings.TrimSuffix(strings.TrimPrefix(p, "/upload/storage/v1/b/"), "/o")
			f.handleUpload(w, r, bkt)

		case strings.HasPrefix(p, "/storage/v1/b/") && strings.HasSuffix(p, "/o") && r.Method == http.MethodGet:
			bkt := strings.TrimSuffix(strings.TrimPrefix(p, "/storage/v1/b/"), "/o")
			f.handleList(w, r, bkt)

		case strings.HasPrefix(p, "/storage/v1/b/") && strings.Contains(p, "/rewriteTo/b/") && r.Method == http.MethodPost:
			rest := strings.TrimPrefix(p, "/storage/v1/b/")
			srcPart, dstPart, _ := strings.Cut(rest, "/rewriteTo/b/")
			srcBkt, srcObjEsc, _ := strings.Cut(srcPart, "/o/")
			dstBkt, dstObjEsc, _ := strings.Cut(dstPart, "/o/")
			srcObj, _ := url.PathUnescape(srcObjEsc)
			dstObj, _ := url.PathUnescape(dstObjEsc)
			f.handleRewrite(w, r, srcBkt, srcObj, dstBkt, dstObj)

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

func (f *fakeAzGCS) handleUpload(w http.ResponseWriter, r *http.Request, bkt string) {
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
	objs, ok := f.objects[bkt]
	if !ok {
		f.mu.Unlock()
		w.WriteHeader(http.StatusNotFound)
		return
	}
	objs[name] = &fakeAzObj{
		body:         body,
		contentType:  ct,
		storageClass: "STANDARD",
		metadata:     meta,
	}
	f.mu.Unlock()

	_ = json.NewEncoder(w).Encode(map[string]any{
		"bucket":       bkt,
		"name":         name,
		"size":         fmt.Sprintf("%d", len(body)),
		"contentType":  ct,
		"storageClass": "STANDARD",
		"metadata":     meta,
	})
}

func (f *fakeAzGCS) handleList(w http.ResponseWriter, r *http.Request, bkt string) {
	prefix := r.URL.Query().Get("prefix")
	f.mu.Lock()
	objs, ok := f.objects[bkt]
	if !ok {
		f.mu.Unlock()
		w.WriteHeader(http.StatusNotFound)
		return
	}
	names := make([]string, 0, len(objs))
	for k := range objs {
		if prefix == "" || strings.HasPrefix(k, prefix) {
			names = append(names, k)
		}
	}
	sort.Strings(names)
	items := make([]map[string]any, 0, len(names))
	for _, n := range names {
		items = append(items, map[string]any{
			"bucket": bkt,
			"name":   n,
			"size":   fmt.Sprintf("%d", len(objs[n].body)),
		})
	}
	f.mu.Unlock()
	_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
}

func (f *fakeAzGCS) handleGet(w http.ResponseWriter, r *http.Request, bkt, name string) {
	f.mu.Lock()
	objs, bOk := f.objects[bkt]
	var obj *fakeAzObj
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
			"bucket":       bkt,
			"name":         name,
			"size":         fmt.Sprintf("%d", len(obj.body)),
			"contentType":  obj.contentType,
			"storageClass": obj.storageClass,
			"metadata":     obj.metadata,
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

func (f *fakeAzGCS) handleDelete(w http.ResponseWriter, bkt, name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	objs, ok := f.objects[bkt]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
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

func (f *fakeAzGCS) handleCompose(w http.ResponseWriter, r *http.Request, bkt, dest string) {
	var req struct {
		SourceObjects []struct {
			Name string `json:"name"`
		} `json:"sourceObjects"`
		Destination struct {
			ContentType string `json:"contentType"`
		} `json:"destination"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	f.mu.Lock()
	defer f.mu.Unlock()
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
			return
		}
		buf.Write(so.body)
	}
	f.composeCalls++
	ct := req.Destination.ContentType
	if ct == "" {
		ct = "application/octet-stream"
	}
	objs[dest] = &fakeAzObj{
		body:         buf.Bytes(),
		contentType:  ct,
		storageClass: "STANDARD",
		metadata:     map[string]string{},
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"bucket":      bkt,
		"name":        dest,
		"size":        fmt.Sprintf("%d", buf.Len()),
		"contentType": ct,
	})
}

func (f *fakeAzGCS) handleRewrite(w http.ResponseWriter, r *http.Request, srcBkt, srcObj, dstBkt, dstObj string) {
	var bodyDoc struct {
		StorageClass string `json:"storageClass"`
	}
	_ = json.NewDecoder(r.Body).Decode(&bodyDoc)

	f.mu.Lock()
	defer f.mu.Unlock()
	objs, ok := f.objects[srcBkt]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	so, exists := objs[srcObj]
	if !exists {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":{"code":404,"message":"not found"}}`))
		return
	}
	sc := bodyDoc.StorageClass
	if sc == "" {
		sc = so.storageClass
	}
	f.rewriteCalls++
	dstObjs := f.objects[dstBkt]
	dstObjs[dstObj] = &fakeAzObj{
		body:         append([]byte(nil), so.body...),
		contentType:  so.contentType,
		storageClass: sc,
		metadata:     so.metadata,
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"done": true,
		"resource": map[string]any{
			"bucket":       dstBkt,
			"name":         dstObj,
			"storageClass": sc,
			"size":         fmt.Sprintf("%d", len(so.body)),
		},
	})
}

func newTestAzClient(t *testing.T, srv *httptest.Server) *Client {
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

func TestCRC64NVMEGoldenAndLeases(t *testing.T) {
	if got := CRC64NVMEAzureBase64([]byte("hello-gcp-bridge")); got != "z+QzxxH3fnY=" {
		t.Fatalf("CRC64NVMEAzureBase64 = %q, want z+QzxxH3fnY=", got)
	}
	lease := NewLeaseHandle("")
	id, err := lease.Acquire(30)
	if err != nil || id == "" || lease.ID() != id {
		t.Fatalf("Acquire failed: %v", err)
	}
	if _, err := lease.Acquire(30); !errors.Is(err, ErrLeaseConflict) {
		t.Fatalf("expected ErrLeaseConflict, got %v", err)
	}
	if err := lease.Renew(45); err != nil {
		t.Fatalf("Renew failed: %v", err)
	}
	if err := lease.Renew(5); err == nil {
		t.Fatal("expected error for invalid renew duration")
	}
	newID, err := lease.Change("custom-lease-id")
	if err != nil || newID != "custom-lease-id" || lease.ID() != "custom-lease-id" {
		t.Fatalf("Change failed: %q err=%v", newID, err)
	}
	if _, err := lease.Change("  "); err == nil {
		t.Fatal("expected error for empty proposed lease ID")
	}
	if err := lease.Release(); err != nil {
		t.Fatalf("Release failed: %v", err)
	}
	if err := lease.Renew(30); !errors.Is(err, ErrLeaseConflict) {
		t.Fatalf("expected ErrLeaseConflict renewing inactive lease, got %v", err)
	}
	if _, err := lease.Change("another"); !errors.Is(err, ErrLeaseConflict) {
		t.Fatalf("expected ErrLeaseConflict changing inactive lease, got %v", err)
	}
}

func TestClientActorPropagationAndErrorMapping(t *testing.T) {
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
	scoped := c.ForAuditActor(core.AuditActor{Actor: "alice@corp.com", OIDCToken: "secret-oidc"})
	if scoped.Native() != native {
		t.Fatal("Native() mismatch")
	}
	if got := fmt.Sprintf("%+v", scoped.base); contains(got, "secret-oidc") {
		t.Fatalf("leaked OIDCToken in BridgeClient: %s", got)
	}
	if err := scoped.ValidatePageRange(0, 100); !errors.Is(err, ErrInvalidPageRange) {
		t.Fatalf("expected ErrInvalidPageRange, got %v", err)
	}
	if err := ValidateRangeCRC64Length(MaxRangeCRC64Bytes + 1); !errors.Is(err, ErrInvalidRangeCRC64) {
		t.Fatalf("expected ErrInvalidRangeCRC64, got %v", err)
	}

	lease, err := scoped.AcquireLease(-1)
	if err != nil || lease.ID() == "" {
		t.Fatalf("AcquireLease failed: %v", err)
	}
	if _, err := scoped.AcquireLease(10); err == nil {
		t.Fatal("expected error for invalid AcquireLease duration")
	}

	// Transient gRPC Unavailable must NOT be swallowed as ErrBlobNotFound.
	unavail := status.Error(codes.Unavailable, "transient")
	mapped := MapError(unavail, true)
	if errors.Is(mapped, ErrBlobNotFound) || !errors.Is(mapped, ErrServiceBusy) {
		t.Fatalf("expected ErrServiceBusy, got %v", mapped)
	}
	if !errors.Is(MapError(&googleapi.Error{Code: 412}, true), ErrConditionNotMet) {
		t.Fatal("expected ErrConditionNotMet for HTTP 412")
	}
	if !errors.Is(MapError(status.Error(codes.FailedPrecondition, "etag"), true), ErrConditionNotMet) {
		t.Fatal("expected ErrConditionNotMet for gRPC FailedPrecondition")
	}
	if !errors.Is(MapError(&googleapi.Error{Code: 409}, true), ErrBlobAlreadyExists) {
		t.Fatal("expected ErrBlobAlreadyExists for HTTP 409")
	}
	if !errors.Is(MapError(status.Error(codes.AlreadyExists, "dup"), true), ErrBlobAlreadyExists) {
		t.Fatal("expected ErrBlobAlreadyExists for gRPC AlreadyExists")
	}
	if !errors.Is(MapError(&googleapi.Error{Code: 403}, true), ErrAccessDenied) {
		t.Fatal("expected ErrAccessDenied for HTTP 403")
	}
	if !errors.Is(MapError(&googleapi.Error{Code: 404}, false), ErrContainerNotFound) {
		t.Fatal("expected ErrContainerNotFound for HTTP 404 container op")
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

func TestAzBlobCRUDRangeListContainersPagesAndTiers(t *testing.T) {
	fake := newFakeAzGCS()
	fake.objects["test-container"][StagingPrefix+"tmp/obj"] = &fakeAzObj{body: []byte("hidden")}
	srv := fake.server()
	defer srv.Close()

	c := newTestAzClient(t, srv).ForAuditActor(core.AuditActor{Actor: "bob@corp.com", Reason: "az-ga"})
	ctx := context.Background()

	payload := []byte("0123456789abcdef")
	crc64Out, md5Out, err := c.UploadBlockBlob(ctx, "test-container", "dir/blob.txt", payload, "text/plain")
	if err != nil {
		t.Fatalf("UploadBlockBlob: %v", err)
	}
	if crc64Out != CRC64NVMEAzureBase64(payload) || md5Out != MD5Base64(payload) {
		t.Fatalf("checksum mismatch crc=%q md5=%q", crc64Out, md5Out)
	}

	got, err := c.DownloadBlob(ctx, "test-container", "dir/blob.txt")
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("DownloadBlob mismatch: %q err=%v", got, err)
	}

	rng1, err := c.DownloadBlobRange(ctx, "test-container", "dir/blob.txt", 2, 4)
	if err != nil || string(rng1) != "2345" {
		t.Fatalf("DownloadBlobRange(2, 4) = %q err=%v", rng1, err)
	}
	rngOpen, err := c.DownloadBlobRange(ctx, "test-container", "dir/blob.txt", 12, -1)
	if err != nil || string(rngOpen) != "cdef" {
		t.Fatalf("DownloadBlobRange(12, -1) = %q err=%v", rngOpen, err)
	}
	rngSuf, err := c.DownloadBlobRange(ctx, "test-container", "dir/blob.txt", -3, -1)
	if err != nil || string(rngSuf) != "def" {
		t.Fatalf("DownloadBlobRange(-3, -1) = %q err=%v", rngSuf, err)
	}
	if _, err := c.DownloadBlobRange(ctx, "test-container", "dir/blob.txt", 100, 4); !errors.Is(err, ErrInvalidRange) {
		t.Fatalf("DownloadBlobRange(100, 4) expected ErrInvalidRange, got %v", err)
	}

	blobs, err := c.ListBlobs(ctx, "test-container", "")
	if err != nil || len(blobs) != 1 || blobs[0] != "dir/blob.txt" {
		t.Fatalf("ListBlobs mismatch: %v err=%v", blobs, err)
	}

	allContainers, err := c.ListContainers(ctx, "proj", "")
	if err != nil || len(allContainers) != 3 {
		t.Fatalf("ListContainers all mismatch: %v err=%v", allContainers, err)
	}
	prefContainers, err := c.ListContainers(ctx, "proj", "logs-")
	if err != nil || len(prefContainers) != 1 || prefContainers[0] != "logs-container" {
		t.Fatalf("ListContainers prefix mismatch: %v err=%v", prefContainers, err)
	}

	// UploadPages
	if err := c.UploadPages(ctx, "test-container", "page.vhd", make([]byte, 512), 1024); err != nil {
		t.Fatalf("UploadPages valid: %v", err)
	}
	if err := c.UploadPages(ctx, "test-container", "page.vhd", make([]byte, 100), 0); !errors.Is(err, ErrInvalidPageRange) {
		t.Fatalf("expected ErrInvalidPageRange, got %v", err)
	}

	// SetStandardBlobTier
	for tier, wantSC := range map[string]string{
		"Hot":     "STANDARD",
		"Cool":    "NEARLINE",
		"Cold":    "COLDLINE",
		"Archive": "ARCHIVE",
	} {
		if err := c.SetStandardBlobTier(ctx, "test-container", "dir/blob.txt", tier); err != nil {
			t.Fatalf("SetStandardBlobTier(%q): %v", tier, err)
		}
		fake.mu.Lock()
		gotSC := fake.objects["test-container"]["dir/blob.txt"].storageClass
		fake.mu.Unlock()
		if gotSC != wantSC {
			t.Fatalf("tier %q mapped to %q, want %q", tier, gotSC, wantSC)
		}
	}
	if err := c.SetStandardBlobTier(ctx, "test-container", "dir/blob.txt", "Unknown"); !errors.Is(err, ErrInvalidTier) {
		t.Fatalf("expected ErrInvalidTier, got %v", err)
	}
	if err := c.SetStandardBlobTier(ctx, "test-container", "missing.txt", "Cool"); !errors.Is(err, ErrBlobNotFound) {
		t.Fatalf("expected ErrBlobNotFound, got %v", err)
	}

	// DeleteBlob
	if err := c.DeleteBlob(ctx, "test-container", "dir/blob.txt"); err != nil {
		t.Fatalf("DeleteBlob: %v", err)
	}
	if _, err := c.DownloadBlob(ctx, "test-container", "dir/blob.txt"); !errors.Is(err, ErrBlobNotFound) {
		t.Fatalf("expected ErrBlobNotFound after delete, got %v", err)
	}
	if err := c.DeleteBlob(ctx, "test-container", "dir/blob.txt"); !errors.Is(err, ErrBlobNotFound) {
		t.Fatalf("expected ErrBlobNotFound on deleting missing blob, got %v", err)
	}
}

func TestStageBlockCommitBlockListAndComposeTree(t *testing.T) {
	fake := newFakeAzGCS()
	srv := fake.server()
	defer srv.Close()

	c := newTestAzClient(t, srv)
	ctx := context.Background()

	// Empty block list -> 0-byte blob
	if err := c.CommitBlockList(ctx, "test-container", "empty.bin", nil, "application/octet-stream"); err != nil {
		t.Fatalf("CommitBlockList empty: %v", err)
	}
	emptyData, err := c.DownloadBlob(ctx, "test-container", "empty.bin")
	if err != nil || len(emptyData) != 0 {
		t.Fatalf("expected 0-byte blob, got len=%d err=%v", len(emptyData), err)
	}

	// Missing staged block -> ErrInvalidBlockList
	if err := c.CommitBlockList(ctx, "test-container", "missing.bin", []string{"unregistered"}, "text/plain"); !errors.Is(err, ErrInvalidBlockList) {
		t.Fatalf("expected ErrInvalidBlockList, got %v", err)
	}
	if _, err := c.StageBlock(ctx, "test-container", "missing.bin", "", []byte("x")); !errors.Is(err, ErrInvalidBlockList) {
		t.Fatalf("expected ErrInvalidBlockList for empty block ID, got %v", err)
	}

	// >32 blocks compose tree + cleanup
	const totalBlocks = 35
	ids := make([]string, 0, totalBlocks)
	var expected bytes.Buffer
	for i := 0; i < totalBlocks; i++ {
		id := fmt.Sprintf("blk-%03d", i)
		chunk := []byte(fmt.Sprintf("[block-%03d]", i))
		crc, err := c.StageBlock(ctx, "test-container", "big-blob.bin", id, chunk)
		if err != nil {
			t.Fatalf("StageBlock(%s): %v", id, err)
		}
		if crc != CRC64NVMEAzureBase64(chunk) {
			t.Fatalf("StageBlock CRC mismatch")
		}
		ids = append(ids, id)
		expected.Write(chunk)
	}

	if err := c.CommitBlockList(ctx, "test-container", "big-blob.bin", ids, "application/octet-stream"); err != nil {
		t.Fatalf("CommitBlockList(35): %v", err)
	}
	if fake.composeCalls < 2 {
		t.Fatalf("expected >= 2 compose calls for 35 blocks, got %d", fake.composeCalls)
	}
	got, err := c.DownloadBlob(ctx, "test-container", "big-blob.bin")
	if err != nil || !bytes.Equal(got, expected.Bytes()) {
		t.Fatalf("composed blob mismatch: len=%d want=%d err=%v", len(got), expected.Len(), err)
	}
	fake.mu.Lock()
	for name := range fake.objects["test-container"] {
		if strings.HasPrefix(name, StagingPrefix) {
			fake.mu.Unlock()
			t.Fatalf("staging object %q leaked after CommitBlockList", name)
		}
	}
	fake.mu.Unlock()
}

func TestConcurrentForAuditActorStageBlockRace(t *testing.T) {
	fake := newFakeAzGCS()
	srv := fake.server()
	defer srv.Close()

	c := newTestAzClient(t, srv)
	ctx := context.Background()

	const workers = 16
	var wg sync.WaitGroup
	blockIDs := make([]string, workers)
	for i := 0; i < workers; i++ {
		blockIDs[i] = fmt.Sprintf("conc-%02d", i)
		wg.Add(1)
		go func(idx int, bid string) {
			defer wg.Done()
			actorClient := c.ForAuditActor(core.AuditActor{Actor: fmt.Sprintf("user-%d@corp.com", idx)})
			if _, err := actorClient.StageBlock(ctx, "test-container", "concurrent.bin", bid, []byte(fmt.Sprintf("p%02d", idx))); err != nil {
				t.Errorf("StageBlock(%s): %v", bid, err)
			}
		}(i, blockIDs[i])
	}
	wg.Wait()

	if err := c.CommitBlockList(ctx, "test-container", "concurrent.bin", blockIDs, "text/plain"); err != nil {
		t.Fatalf("CommitBlockList concurrent: %v", err)
	}
	got, err := c.DownloadBlob(ctx, "test-container", "concurrent.bin")
	if err != nil || len(got) != workers*3 {
		t.Fatalf("concurrent DownloadBlob len=%d want=%d err=%v", len(got), workers*3, err)
	}
}

func TestAzBlobDownloadRangeHTTP416(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		_, _ = w.Write([]byte(`{"error":{"code":416,"message":"Requested range not satisfiable"}}`))
	}))
	defer srv.Close()

	c := newTestAzClient(t, srv)
	_, err := c.DownloadBlobRange(context.Background(), "test-container", "dir/blob.txt", 100, 4)
	if !errors.Is(err, ErrInvalidRange) {
		t.Fatalf("DownloadBlobRange(100, 4) expected ErrInvalidRange, got %v", err)
	}
	var gerr *googleapi.Error
	if errors.As(err, &gerr) {
		t.Fatalf("DownloadBlobRange(100, 4) must not leak *googleapi.Error, got %+v", gerr)
	}
}

func contains(s, sub string) bool {
	return len(sub) > 0 && len(s) >= len(sub) && stringIndex(s, sub) >= 0
}

func stringIndex(s, sub string) int {
	for i := 0; i <= len(s)-len(sub); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

package azblob

import (
	"bytes"
	"context"
	"encoding/base64"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/gcsstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
)

func newSharedStoreReplica(t *testing.T, store gcsstore.Backend, pageBlobMode bool) *Handler {
	t.Helper()
	deriver, err := auth.NewHMACUDKDeriver(bytes.Repeat([]byte{0x5a}, 32))
	if err != nil {
		t.Fatalf("NewHMACUDKDeriver: %v", err)
	}
	return NewHandler(HandlerOptions{
		Store:        store,
		AccountName:  "e2e",
		UDKDeriver:   deriver,
		PageBlobMode: pageBlobMode,
	})
}

func TestMultiReplicaSharedGCSState(t *testing.T) {
	ctx := context.Background()
	store := gcsstore.NewMemoryBackend()
	if _, err := store.CreateBucket(ctx, "testcontainer", false); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}

	replicaA := newSharedStoreReplica(t, store, true)
	replicaB := newSharedStoreReplica(t, store, true)

	// 1. PutBlock on A -> GetBlockList & PutBlockList on B -> follow-up <Committed> + <Uncommitted> across replicas.
	b1 := base64.StdEncoding.EncodeToString([]byte("blk-1"))
	b2 := base64.StdEncoding.EncodeToString([]byte("blk-2"))
	b3 := base64.StdEncoding.EncodeToString([]byte("blk-3"))

	if rr := doAzReq(replicaA, http.MethodPut, "/e2e/testcontainer/multi.bin?comp=block&blockid="+b1, nil, []byte("hello ")); rr.Code != http.StatusCreated {
		t.Fatalf("A PutBlock b1 = %d %s", rr.Code, rr.Body.String())
	}
	if rr := doAzReq(replicaA, http.MethodPut, "/e2e/testcontainer/multi.bin?comp=block&blockid="+b2, nil, []byte("world")); rr.Code != http.StatusCreated {
		t.Fatalf("A PutBlock b2 = %d %s", rr.Code, rr.Body.String())
	}
	uncommB := doAzReq(replicaB, http.MethodGet, "/e2e/testcontainer/multi.bin?comp=blocklist&blocklisttype=uncommitted", nil, nil)
	if uncommB.Code != http.StatusOK || !strings.Contains(uncommB.Body.String(), b1) || !strings.Contains(uncommB.Body.String(), b2) {
		t.Fatalf("B GetBlockList(uncommitted) = %d %s", uncommB.Code, uncommB.Body.String())
	}
	xmlCommit1 := `<BlockList><Uncommitted>` + b1 + `</Uncommitted><Uncommitted>` + b2 + `</Uncommitted></BlockList>`
	if rr := doAzReq(replicaB, http.MethodPut, "/e2e/testcontainer/multi.bin?comp=blocklist", map[string]string{"x-ms-meta-env": "prod"}, []byte(xmlCommit1)); rr.Code != http.StatusCreated {
		t.Fatalf("B PutBlockList = %d %s", rr.Code, rr.Body.String())
	}
	gotA := doAzReq(replicaA, http.MethodGet, "/e2e/testcontainer/multi.bin", nil, nil)
	if gotA.Code != http.StatusOK || gotA.Body.String() != "hello world" {
		t.Fatalf("A GetBlob = (%d, %q), want 'hello world'", gotA.Code, gotA.Body.String())
	}
	// Verify internal x-bridge-* metadata keys never leak via X-Ms-Meta-*.
	for hk := range gotA.Header() {
		if strings.HasPrefix(strings.ToLower(hk), "x-ms-meta-x-bridge-") {
			t.Fatalf("leaked internal metadata header: %s", hk)
		}
	}
	if rr := doAzReq(replicaA, http.MethodPut, "/e2e/testcontainer/multi.bin?comp=block&blockid="+b3, nil, []byte("!")); rr.Code != http.StatusCreated {
		t.Fatalf("A PutBlock b3 = %d %s", rr.Code, rr.Body.String())
	}
	xmlCommit2 := `<BlockList><Committed>` + b1 + `</Committed><Committed>` + b2 + `</Committed><Uncommitted>` + b3 + `</Uncommitted></BlockList>`
	if rr := doAzReq(replicaB, http.MethodPut, "/e2e/testcontainer/multi.bin?comp=blocklist", nil, []byte(xmlCommit2)); rr.Code != http.StatusCreated {
		t.Fatalf("B PutBlockList(committed+uncommitted) = %d %s", rr.Code, rr.Body.String())
	}
	gotA2 := doAzReq(replicaA, http.MethodGet, "/e2e/testcontainer/multi.bin", nil, nil)
	if gotA2.Code != http.StatusOK || gotA2.Body.String() != "hello world!" {
		t.Fatalf("A GetBlob after second commit = (%d, %q), want 'hello world!'", gotA2.Code, gotA2.Body.String())
	}

	// 2. Lease mutual exclusion across replicas (acquire on A -> conflict on B -> CAS race -> release on B).
	acq := doAzReq(replicaA, http.MethodPut, "/e2e/testcontainer/multi.bin?comp=lease", map[string]string{
		"x-ms-lease-action":   "acquire",
		"x-ms-lease-duration": "30",
	}, nil)
	if acq.Code != http.StatusCreated {
		t.Fatalf("A acquire lease = %d %s", acq.Code, acq.Body.String())
	}
	leaseID := acq.Header().Get("X-Ms-Lease-Id")
	if rr := doAzReq(replicaB, http.MethodPut, "/e2e/testcontainer/multi.bin?comp=lease", map[string]string{
		"x-ms-lease-action":   "acquire",
		"x-ms-lease-duration": "30",
	}, nil); rr.Code != http.StatusConflict {
		t.Fatalf("B competing acquire = %d, want 409", rr.Code)
	}
	if rr := doAzReq(replicaB, http.MethodPut, "/e2e/testcontainer/multi.bin?comp=metadata", map[string]string{
		"x-ms-meta-new": "v",
	}, nil); rr.Code != http.StatusPreconditionFailed {
		t.Fatalf("B metadata write without lease = %d, want 412", rr.Code)
	}
	if rr := doAzReq(replicaB, http.MethodPut, "/e2e/testcontainer/multi.bin?comp=metadata", map[string]string{
		"x-ms-lease-id": leaseID,
		"x-ms-meta-new": "v",
	}, nil); rr.Code != http.StatusOK {
		t.Fatalf("B metadata write with lease = %d %s", rr.Code, rr.Body.String())
	}
	if rr := doAzReq(replicaB, http.MethodPut, "/e2e/testcontainer/multi.bin?comp=lease", map[string]string{
		"x-ms-lease-action": "release",
		"x-ms-lease-id":     leaseID,
	}, nil); rr.Code != http.StatusOK {
		t.Fatalf("B release lease = %d %s", rr.Code, rr.Body.String())
	}

	// Concurrent acquire race across A & B must yield exactly 1 winner.
	var winners atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		h := replicaA
		if i%2 == 1 {
			h = replicaB
		}
		go func(handler *Handler) {
			defer wg.Done()
			rr := doAzReq(handler, http.MethodPut, "/e2e/testcontainer/multi.bin?comp=lease", map[string]string{
				"x-ms-lease-action":   "acquire",
				"x-ms-lease-duration": "30",
			}, nil)
			if rr.Code == http.StatusCreated {
				winners.Add(1)
			}
		}(h)
	}
	wg.Wait()
	if got := winners.Load(); got != 1 {
		t.Fatalf("concurrent multi-replica lease acquire winners = %d, want 1", got)
	}

	// 3. PageBlob create & PutPage on A -> GetPageRanges, GetBlob, and clear on B.
	if rr := doAzReq(replicaA, http.MethodPut, "/e2e/testcontainer/disk.vhd", map[string]string{
		"x-ms-blob-type":           "PageBlob",
		"x-ms-blob-content-length": "2048",
	}, nil); rr.Code != http.StatusCreated {
		t.Fatalf("A PutBlob PageBlob = %d %s", rr.Code, rr.Body.String())
	}
	pageData := bytes.Repeat([]byte("P"), 1024)
	if rr := doAzReq(replicaA, http.MethodPut, "/e2e/testcontainer/disk.vhd?comp=page", map[string]string{
		"x-ms-page-write": "update",
		"x-ms-range":      "bytes=512-1535",
	}, pageData); rr.Code != http.StatusCreated {
		t.Fatalf("A PutPage update = %d %s", rr.Code, rr.Body.String())
	}
	rangesB := doAzReq(replicaB, http.MethodGet, "/e2e/testcontainer/disk.vhd?comp=pagelist", nil, nil)
	if rangesB.Code != http.StatusOK || !strings.Contains(rangesB.Body.String(), "<Start>512</Start><End>1535</End>") {
		t.Fatalf("B GetPageRanges = %d %s", rangesB.Code, rangesB.Body.String())
	}
	pageGetB := doAzReq(replicaB, http.MethodGet, "/e2e/testcontainer/disk.vhd", map[string]string{
		"x-ms-range": "bytes=512-1023",
	}, nil)
	if pageGetB.Code != http.StatusPartialContent || !bytes.Equal(pageGetB.Body.Bytes(), bytes.Repeat([]byte("P"), 512)) {
		t.Fatalf("B GetBlob(PageBlob range) = (%d, len=%d)", pageGetB.Code, pageGetB.Body.Len())
	}
	if rr := doAzReq(replicaB, http.MethodPut, "/e2e/testcontainer/disk.vhd?comp=page", map[string]string{
		"x-ms-page-write": "clear",
		"x-ms-range":      "bytes=512-1023",
	}, nil); rr.Code != http.StatusCreated {
		t.Fatalf("B PutPage clear = %d %s", rr.Code, rr.Body.String())
	}
	rangesA := doAzReq(replicaA, http.MethodGet, "/e2e/testcontainer/disk.vhd?comp=pagelist", nil, nil)
	if rangesA.Code != http.StatusOK || !strings.Contains(rangesA.Body.String(), "<Start>1024</Start><End>1535</End>") {
		t.Fatalf("A GetPageRanges after B clear = %d %s", rangesA.Code, rangesA.Body.String())
	}

	// 4. AppendBlob create & AppendBlock on A -> AppendBlock (with appendpos) & HeadBlob on B.
	if rr := doAzReq(replicaA, http.MethodPut, "/e2e/testcontainer/events.log", map[string]string{
		"x-ms-blob-type": "AppendBlob",
	}, nil); rr.Code != http.StatusCreated {
		t.Fatalf("A PutBlob AppendBlob = %d %s", rr.Code, rr.Body.String())
	}
	if rr := doAzReq(replicaA, http.MethodPut, "/e2e/testcontainer/events.log?comp=appendblock", nil, []byte("line1\n")); rr.Code != http.StatusCreated {
		t.Fatalf("A AppendBlock 1 = %d %s", rr.Code, rr.Body.String())
	}
	appB := doAzReq(replicaB, http.MethodPut, "/e2e/testcontainer/events.log?comp=appendblock", map[string]string{
		"x-ms-blob-condition-appendpos": "6",
	}, []byte("line2\n"))
	if appB.Code != http.StatusCreated || appB.Header().Get("X-Ms-Blob-Committed-Block-Count") != "2" {
		t.Fatalf("B AppendBlock 2 = (%d, count=%q, body=%s)", appB.Code, appB.Header().Get("X-Ms-Blob-Committed-Block-Count"), appB.Body.String())
	}
	headB := doAzReq(replicaB, http.MethodHead, "/e2e/testcontainer/events.log", nil, nil)
	if headB.Code != http.StatusOK || headB.Header().Get("X-Ms-Blob-Type") != "AppendBlob" || headB.Header().Get("X-Ms-Blob-Committed-Block-Count") != "2" {
		t.Fatalf("B HeadBlob AppendBlob = (%d, type=%q, count=%q)", headB.Code, headB.Header().Get("X-Ms-Blob-Type"), headB.Header().Get("X-Ms-Blob-Committed-Block-Count"))
	}
	// SetBlobMetadata on B must preserve AppendBlob kind and never leak x-bridge-* headers.
	if rr := doAzReq(replicaB, http.MethodPut, "/e2e/testcontainer/events.log?comp=metadata", map[string]string{
		"x-ms-meta-app": "worker",
	}, nil); rr.Code != http.StatusOK {
		t.Fatalf("B SetBlobMetadata = %d %s", rr.Code, rr.Body.String())
	}
	headA := doAzReq(replicaA, http.MethodHead, "/e2e/testcontainer/events.log", nil, nil)
	if headA.Header().Get("X-Ms-Blob-Type") != "AppendBlob" || headA.Header().Get("X-Ms-Meta-App") != "worker" {
		t.Fatalf("A HeadBlob after B SetBlobMetadata: type=%q app=%q", headA.Header().Get("X-Ms-Blob-Type"), headA.Header().Get("X-Ms-Meta-App"))
	}
	for hk := range headA.Header() {
		if strings.HasPrefix(strings.ToLower(hk), "x-ms-meta-x-bridge-") {
			t.Fatalf("HeadBlob leaked internal metadata header: %s", hk)
		}
	}

	// 5. Missing container returns 404 ContainerNotFound (never 409 LeaseLost).
	missing := doAzReq(replicaA, http.MethodGet, "/e2e/does-not-exist-container/missing.bin", nil, nil)
	if missing.Code != http.StatusNotFound || !strings.Contains(missing.Body.String(), "ContainerNotFound") {
		t.Fatalf("missing container GET = (%d, %s), want 404 ContainerNotFound", missing.Code, missing.Body.String())
	}

	// 6. 12 concurrent AppendBlock calls against one AppendBlob all succeed with 201 and count=12.
	if rr := doAzReq(replicaA, http.MethodPut, "/e2e/testcontainer/conc.log", map[string]string{
		"x-ms-blob-type": "AppendBlob",
	}, nil); rr.Code != http.StatusCreated {
		t.Fatalf("create conc.log = %d %s", rr.Code, rr.Body.String())
	}
	const workers = 12
	errs := make(chan string, workers)
	var awg sync.WaitGroup
	for i := 0; i < workers; i++ {
		awg.Add(1)
		go func(idx int) {
			defer awg.Done()
			rr := doAzReq(replicaA, http.MethodPut, "/e2e/testcontainer/conc.log?comp=appendblock", nil, []byte("x"))
			if rr.Code != http.StatusCreated {
				errs <- rr.Body.String()
			}
		}(i)
	}
	awg.Wait()
	close(errs)
	for msg := range errs {
		t.Fatalf("concurrent AppendBlock failed: %s", msg)
	}
	concHead := doAzReq(replicaB, http.MethodHead, "/e2e/testcontainer/conc.log", nil, nil)
	if concHead.Code != http.StatusOK ||
		concHead.Header().Get("X-Ms-Blob-Type") != "AppendBlob" ||
		concHead.Header().Get("X-Ms-Blob-Committed-Block-Count") != "12" {
		t.Fatalf("conc.log HeadBlob = (%d, type=%q, count=%q)",
			concHead.Code,
			concHead.Header().Get("X-Ms-Blob-Type"),
			concHead.Header().Get("X-Ms-Blob-Committed-Block-Count"))
	}
}

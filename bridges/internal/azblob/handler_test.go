package azblob

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/gcsstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func newTestAzHandlerWithOptions(t *testing.T, pageBlobMode bool) *Handler {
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
		Store:        store,
		AccountName:  "e2e",
		UDKDeriver:   deriver,
		PageBlobMode: pageBlobMode,
	})
}

func newTestAzHandler(t *testing.T) *Handler {
	return newTestAzHandlerWithOptions(t, false)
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
	h := newTestAzHandlerWithOptions(t, true)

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
	h := newTestAzHandlerWithOptions(t, true)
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

type captureAzAuditSink struct {
	mu      sync.Mutex
	records []audit.Record
}

func (s *captureAzAuditSink) Emit(_ context.Context, rec audit.Record) error {
	s.mu.Lock()
	s.records = append(s.records, rec)
	s.mu.Unlock()
	return nil
}

func (s *captureAzAuditSink) Records() []audit.Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]audit.Record, len(s.records))
	copy(out, s.records)
	return out
}

func makeAzTestHS256JWT(t *testing.T, kid, secret, sub string) string {
	t.Helper()
	hdr, _ := json.Marshal(map[string]string{"alg": "HS256", "typ": "JWT", "kid": kid})
	now := time.Now().Unix()
	claims, _ := json.Marshal(map[string]any{
		"sub":   sub,
		"email": sub,
		"iss":   "https://issuer.e2e.local",
		"aud":   "cloud-migration-bridges",
		"iat":   now - 10,
		"exp":   now + 3600,
	})
	sigIn := base64.RawURLEncoding.EncodeToString(hdr) + "." + base64.RawURLEncoding.EncodeToString(claims)
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(sigIn))
	return sigIn + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func TestAzBlobExplicitBearerAuthRegressions(t *testing.T) {
	store := gcsstore.NewMemoryBackend()
	if _, err := store.CreateBucket(context.Background(), "testcontainer", false); err != nil {
		t.Fatal(err)
	}
	deriver, err := auth.NewHMACUDKDeriver(nil)
	if err != nil {
		t.Fatal(err)
	}
	jwks, err := auth.NewJWKSVerifier(auth.JWKSVerifierConfig{
		TestHMACSecret:   []byte("e2e-test-hmac-secret-0123456789abcdef"),
		TestHMACKeyID:    "e2e-test-key",
		AllowedAudiences: []string{"cloud-migration-bridges"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = jwks.Close() }()

	sink := &captureAzAuditSink{}
	emitter, err := audit.NewEmitter(audit.Config{
		Profile: audit.ProfileMutationsAndDenials,
		Sink:    sink,
	})
	if err != nil {
		t.Fatal(err)
	}

	h := NewHandler(HandlerOptions{
		Store:        store,
		AccountName:  "e2e",
		UDKDeriver:   deriver,
		JWKSVerifier: jwks,
	})
	p, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
		Config: bridgecore.Config{
			BridgeName: "azure-blob-storage",
			ListenAddr: "127.0.0.1:8089",
			AuthMode:   auth.AuthModeWorkloadPassthrough,
			CPGuard: cpguard.Config{
				TerraformModule: "//terraform/modules/azure-blob-storage",
			},
		},
		AuditEmitter:         emitter,
		GCPBackendName:       "gcs",
		DefaultProtocol:      protocol.ProtocolAzureREST,
		DefaultAzureSurface:  "blob",
		OperationClassifier:  h.OperationClassifier,
		AuditTargetExtractor: ExtractAuditTarget,
		Handler:              h,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Telemetry.Shutdown(context.Background()) }()

	// 1. Forged, bare, and HTAB Bearer headers MUST fail closed with 401 in WORKLOAD_PASSTHROUGH.
	for _, hdr := range []string{"Bearer forged.bad.jwt", "Bearer", "Bearer\t", "Bearer\tforged.bad.jwt"} {
		rr := doAzReq(p, http.MethodGet, "/?comp=list", map[string]string{"Authorization": hdr}, nil)
		if rr.Code != http.StatusUnauthorized {
			t.Fatalf("GET /?comp=list with %q = %d, want 401 (body=%s)", hdr, rr.Code, rr.Body.String())
		}
	}

	// 2. Dual Authorization headers MUST fail closed with 401.
	validTok := makeAzTestHS256JWT(t, "e2e-test-key", "e2e-test-hmac-secret-0123456789abcdef", "l3-actor@corp.com")
	dualReq := httptest.NewRequest(http.MethodGet, "/?comp=list", nil)
	dualReq.Host = "127.0.0.1:8089"
	dualReq.Header.Set("x-ms-version", "2026-10-06")
	dualReq.Header.Add("Authorization", "Custom dummy")
	dualReq.Header.Add("Authorization", "Bearer "+validTok)
	dualRR := httptest.NewRecorder()
	p.ServeHTTP(dualRR, dualReq)
	if dualRR.Code != http.StatusUnauthorized {
		t.Fatalf("dual Authorization = %d, want 401", dualRR.Code)
	}

	// 3. Valid Bearer JWT (space or tab) succeeds in WORKLOAD_PASSTHROUGH (E2E-T1-F03-03).
	for i, hdr := range []string{"Bearer " + validTok, "Bearer\t" + validTok} {
		putRR := doAzReq(p, http.MethodPut, fmt.Sprintf("/testcontainer/audit-%d.txt", i), map[string]string{
			"Authorization":  hdr,
			"x-ms-blob-type": "BlockBlob",
		}, []byte("audit-l3"))
		if putRR.Code != http.StatusCreated {
			t.Fatalf("PUT with valid %q = %d, want 201 (body=%s)", hdr[:8], putRR.Code, putRR.Body.String())
		}
	}

	// 4. Unauthenticated request in WORKLOAD_PASSTHROUGH still succeeds.
	anonRR := doAzReq(p, http.MethodGet, "/?comp=list", nil, nil)
	if anonRR.Code != http.StatusOK {
		t.Fatalf("unauthenticated GET /?comp=list = %d, want 200", anonRR.Code)
	}

	// 5. L4 audit recorded DENY for forged Bearer and ALLOW with ActorVerified for valid Bearer.
	var sawDeny, sawVerifiedAllow bool
	for _, rec := range sink.Records() {
		if rec.Category == audit.CategoryDeny {
			sawDeny = true
		}
		if rec.Category == audit.CategoryDataWrite && rec.ActorVerified && rec.SourcePrincipal.FederatedSubject == "l3-actor@corp.com" {
			sawVerifiedAllow = true
		}
	}
	if !sawDeny || !sawVerifiedAllow {
		t.Fatalf("expected L4 deny + verified allow audit records, got %+v", sink.Records())
	}

	// 6. Standalone handler with JWKSVerifier == nil fails closed on explicit Bearer and allows unauthenticated.
	hNil := newTestAzHandler(t)
	for _, hdr := range []string{"Bearer forged.bad.jwt", "Bearer", "Bearer\tforged.bad.jwt"} {
		rr := doAzReq(hNil, http.MethodGet, "/?comp=list", map[string]string{"Authorization": hdr}, nil)
		if rr.Code != http.StatusUnauthorized {
			t.Fatalf("nil JWKSVerifier %q = %d, want 401", hdr, rr.Code)
		}
	}
	if rrOK := doAzReq(hNil, http.MethodGet, "/?comp=list", nil, nil); rrOK.Code != http.StatusOK {
		t.Fatalf("nil JWKSVerifier unauthenticated = %d, want 200", rrOK.Code)
	}
}

func TestAzBlobPutBlockUniqueStagingAndEmptyBlockListMD5AndConditions(t *testing.T) {
	h := newTestAzHandler(t)
	blkID := base64.StdEncoding.EncodeToString([]byte("blk-same-id"))

	// 1. Stage v1 and commit via <Latest>.
	if r := doAzReq(h, http.MethodPut, "/e2e/testcontainer/reblock.bin?comp=block&blockid="+blkID, nil, []byte("v1-")); r.Code != http.StatusCreated {
		t.Fatalf("PutBlock v1 = %d", r.Code)
	}
	bl1 := fmt.Sprintf("<BlockList><Latest>%s</Latest></BlockList>", blkID)
	c1 := doAzReq(h, http.MethodPut, "/e2e/testcontainer/reblock.bin?comp=blocklist", nil, []byte(bl1))
	if c1.Code != http.StatusCreated {
		t.Fatalf("PutBlockList c1 = %d body=%s", c1.Code, c1.Body.String())
	}
	etag1 := c1.Header().Get("ETag")

	// 2. Stage v2 with the SAME blockID; must NOT overwrite committed v1 staging object!
	if r := doAzReq(h, http.MethodPut, "/e2e/testcontainer/reblock.bin?comp=block&blockid="+blkID, nil, []byte("v2")); r.Code != http.StatusCreated {
		t.Fatalf("PutBlock v2 = %d", r.Code)
	}

	// Stale If-Match on PutBlockList must fail with 412.
	badCond := doAzReq(h, http.MethodPut, "/e2e/testcontainer/reblock.bin?comp=blocklist", map[string]string{
		"If-Match": `"0xDEADBEEF"`,
	}, []byte(fmt.Sprintf("<BlockList><Committed>%s</Committed><Uncommitted>%s</Uncommitted></BlockList>", blkID, blkID)))
	if badCond.Code != http.StatusPreconditionFailed {
		t.Fatalf("PutBlockList stale If-Match = %d, want 412", badCond.Code)
	}

	// Valid If-Match commits <Committed> + <Uncommitted> -> "v1-v2".
	c2 := doAzReq(h, http.MethodPut, "/e2e/testcontainer/reblock.bin?comp=blocklist", map[string]string{
		"If-Match": etag1,
	}, []byte(fmt.Sprintf("<BlockList><Committed>%s</Committed><Uncommitted>%s</Uncommitted></BlockList>", blkID, blkID)))
	if c2.Code != http.StatusCreated {
		t.Fatalf("PutBlockList c2 = %d body=%s", c2.Code, c2.Body.String())
	}
	get := doAzReq(h, http.MethodGet, "/e2e/testcontainer/reblock.bin", nil, nil)
	if get.Code != http.StatusOK || get.Body.String() != "v1-v2" {
		t.Fatalf("GetBlob after Committed+Uncommitted = (%d, %q), want v1-v2", get.Code, get.Body.String())
	}

	// 3. Empty PutBlockList must emit Content-MD5.
	emptyRes := doAzReq(h, http.MethodPut, "/e2e/testcontainer/empty.bin?comp=blocklist", nil, []byte("<BlockList></BlockList>"))
	if emptyRes.Code != http.StatusCreated {
		t.Fatalf("empty PutBlockList = %d body=%s", emptyRes.Code, emptyRes.Body.String())
	}
	if md5Hdr := emptyRes.Header().Get("Content-MD5"); md5Hdr != "1B2M2Y8AsgTpgAmY7PhCfg==" {
		t.Fatalf("empty PutBlockList Content-MD5 = %q, want 1B2M2Y8AsgTpgAmY7PhCfg==", md5Hdr)
	}
}

func TestAzBlobAppendBlobConcurrentFlushAndNegativeHeaders(t *testing.T) {
	h := newTestAzHandler(t)
	if res := doAzReq(h, http.MethodPut, "/e2e/testcontainer/conc.log", map[string]string{
		"x-ms-blob-type": "AppendBlob",
	}, nil); res.Code != http.StatusCreated {
		t.Fatalf("create AppendBlob = %d", res.Code)
	}

	// Negative appendpos / maxsize must return 400 InvalidHeaderValue.
	if res := doAzReq(h, http.MethodPut, "/e2e/testcontainer/conc.log?comp=appendblock", map[string]string{
		"x-ms-blob-condition-appendpos": "-1",
	}, []byte("x")); res.Code != http.StatusBadRequest || res.Header().Get("x-ms-error-code") != "InvalidHeaderValue" {
		t.Fatalf("negative appendpos = (%d, %q), want 400 InvalidHeaderValue", res.Code, res.Header().Get("x-ms-error-code"))
	}
	if res := doAzReq(h, http.MethodPut, "/e2e/testcontainer/conc.log?comp=appendblock", map[string]string{
		"x-ms-blob-condition-maxsize": "-5",
	}, []byte("x")); res.Code != http.StatusBadRequest || res.Header().Get("x-ms-error-code") != "InvalidHeaderValue" {
		t.Fatalf("negative maxsize = (%d, %q), want 400 InvalidHeaderValue", res.Code, res.Header().Get("x-ms-error-code"))
	}

	// 16 concurrent AppendBlocks on an empty AppendBlob must never drop bytes under -race.
	const n = 16
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		idx := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			chunk := []byte(fmt.Sprintf("[%02d]", idx))
			res := doAzReq(h, http.MethodPut, "/e2e/testcontainer/conc.log?comp=appendblock", nil, chunk)
			if res.Code != http.StatusCreated {
				t.Errorf("concurrent AppendBlock %d = %d body=%s", idx, res.Code, res.Body.String())
			}
		}()
	}
	close(start)
	wg.Wait()

	get := doAzReq(h, http.MethodGet, "/e2e/testcontainer/conc.log", nil, nil)
	if get.Code != http.StatusOK {
		t.Fatalf("GetBlob conc.log = %d", get.Code)
	}
	if gotLen := len(get.Body.Bytes()); gotLen != n*4 {
		t.Fatalf("conc.log length = %d, want %d (body=%q)", gotLen, n*4, get.Body.String())
	}
	if gotCount := get.Header().Get("X-Ms-Blob-Committed-Block-Count"); gotCount != fmt.Sprintf("%d", n) {
		t.Fatalf("Committed-Block-Count = %q, want %d", gotCount, n)
	}
	for i := 0; i < n; i++ {
		tok := fmt.Sprintf("[%02d]", i)
		if !strings.Contains(get.Body.String(), tok) {
			t.Fatalf("missing appended chunk %q in %q", tok, get.Body.String())
		}
	}
}

func TestAzBlobLeaseBreakEdgeCases(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	store := gcsstore.NewMemoryBackend()
	if _, err := store.CreateBucket(context.Background(), "testcontainer", false); err != nil {
		t.Fatal(err)
	}
	h := NewHandler(HandlerOptions{
		Store:       store,
		AccountName: "e2e",
		Clock:       func() time.Time { return now },
	})
	if res := doAzReq(h, http.MethodPut, "/e2e/testcontainer/lease.txt", map[string]string{
		"x-ms-blob-type": "BlockBlob",
	}, []byte("data")); res.Code != http.StatusCreated {
		t.Fatalf("PutBlob = %d", res.Code)
	}

	// Acquire 60s lease.
	acq := doAzReq(h, http.MethodPut, "/e2e/testcontainer/lease.txt?comp=lease", map[string]string{
		"x-ms-lease-action":   "acquire",
		"x-ms-lease-duration": "60",
	}, nil)
	if acq.Code != http.StatusCreated {
		t.Fatalf("acquire = %d", acq.Code)
	}

	// breakPeriod > 60 must be rejected with 400 InvalidHeaderValue.
	badBP := doAzReq(h, http.MethodPut, "/e2e/testcontainer/lease.txt?comp=lease", map[string]string{
		"x-ms-lease-action":       "break",
		"x-ms-lease-break-period": "61",
	}, nil)
	if badBP.Code != http.StatusBadRequest || badBP.Header().Get("x-ms-error-code") != "InvalidHeaderValue" {
		t.Fatalf("breakPeriod=61 = (%d, %q), want 400 InvalidHeaderValue", badBP.Code, badBP.Header().Get("x-ms-error-code"))
	}

	// First break with 20s -> Breaking with X-Ms-Lease-Time: 20.
	brk1 := doAzReq(h, http.MethodPut, "/e2e/testcontainer/lease.txt?comp=lease", map[string]string{
		"x-ms-lease-action":       "break",
		"x-ms-lease-break-period": "20",
	}, nil)
	if brk1.Code != http.StatusAccepted || brk1.Header().Get("X-Ms-Lease-Time") != "20" {
		t.Fatalf("break1 = (%d, time=%q), want 202 time=20", brk1.Code, brk1.Header().Get("X-Ms-Lease-Time"))
	}

	// Advance 5s, repeat break with 40s -> must clamp to min(15s remaining, 40s) = 15s!
	now = now.Add(5 * time.Second)
	brk2 := doAzReq(h, http.MethodPut, "/e2e/testcontainer/lease.txt?comp=lease", map[string]string{
		"x-ms-lease-action":       "break",
		"x-ms-lease-break-period": "40",
	}, nil)
	if brk2.Code != http.StatusAccepted || brk2.Header().Get("X-Ms-Lease-Time") != "15" {
		t.Fatalf("break2 = (%d, time=%q), want 202 time=15 (clamped)", brk2.Code, brk2.Header().Get("X-Ms-Lease-Time"))
	}

	// Advance past break time -> Broken; repeated break returns idempotent 202 X-Ms-Lease-Time: 0.
	now = now.Add(20 * time.Second)
	brk3 := doAzReq(h, http.MethodPut, "/e2e/testcontainer/lease.txt?comp=lease", map[string]string{
		"x-ms-lease-action":       "break",
		"x-ms-lease-break-period": "10",
	}, nil)
	if brk3.Code != http.StatusAccepted || brk3.Header().Get("X-Ms-Lease-Time") != "0" {
		t.Fatalf("break3 when broken = (%d, time=%q), want 202 time=0", brk3.Code, brk3.Header().Get("X-Ms-Lease-Time"))
	}
}

func TestAzBlobMetadataPreconditionAndNativeGCSPreservation(t *testing.T) {
	store := gcsstore.NewMemoryBackend()
	if _, err := store.CreateBucket(context.Background(), "testcontainer", false); err != nil {
		t.Fatal(err)
	}
	objMeta, err := store.PutObject(context.Background(), gcsstore.PutObjectInput{
		Bucket: "testcontainer",
		Name:   "bilingual.bin",
		Body:   bytes.NewReader([]byte("native-gcs")),
		Metadata: map[string]string{
			"native_owner": "stage3-svc",
			"native_tier":  "gold",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	h := NewHandler(HandlerOptions{Store: store, AccountName: "e2e"})
	curETag := protocol.FormatAzureETag(objMeta.Generation)

	// 1. Stale If-Match on PUT ?comp=metadata must fail with 412 (B-3).
	stale := doAzReq(h, http.MethodPut, "/e2e/testcontainer/bilingual.bin?comp=metadata", map[string]string{
		"If-Match":      `"0x999999"`,
		"x-ms-meta-az1": "v1",
	}, nil)
	if stale.Code != http.StatusPreconditionFailed {
		t.Fatalf("PUT ?comp=metadata stale If-Match = %d, want 412", stale.Code)
	}

	// 2. Valid If-Match adds az1 while preserving native_owner & native_tier (B-4).
	ok1 := doAzReq(h, http.MethodPut, "/e2e/testcontainer/bilingual.bin?comp=metadata", map[string]string{
		"If-Match":      curETag,
		"x-ms-meta-az1": "v1",
	}, nil)
	if ok1.Code != http.StatusOK {
		t.Fatalf("PUT ?comp=metadata valid If-Match = %d body=%s", ok1.Code, ok1.Body.String())
	}
	head1, err := store.HeadObject(context.Background(), "testcontainer", "bilingual.bin", "")
	if err != nil {
		t.Fatal(err)
	}
	if head1.Metadata["native_owner"] != "stage3-svc" || head1.Metadata["native_tier"] != "gold" || head1.Metadata["az1"] != "v1" {
		t.Fatalf("metadata after ok1 = %+v, want native_* + az1=v1", head1.Metadata)
	}

	// 3. Subsequent PUT ?comp=metadata replaces az1 with az2 while still preserving native_*.
	ok2 := doAzReq(h, http.MethodPut, "/e2e/testcontainer/bilingual.bin?comp=metadata", map[string]string{
		"x-ms-meta-az2": "v2",
	}, nil)
	if ok2.Code != http.StatusOK {
		t.Fatalf("PUT ?comp=metadata ok2 = %d", ok2.Code)
	}
	head2, err := store.HeadObject(context.Background(), "testcontainer", "bilingual.bin", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, hasAz1 := head2.Metadata["az1"]; hasAz1 {
		t.Fatalf("expected old Azure key az1 to be replaced, got %+v", head2.Metadata)
	}
	if head2.Metadata["native_owner"] != "stage3-svc" || head2.Metadata["native_tier"] != "gold" || head2.Metadata["az2"] != "v2" {
		t.Fatalf("metadata after ok2 = %+v, want native_* + az2=v2", head2.Metadata)
	}
}

func TestAzBlobMetadataETagRotationAndStaleIfMatch(t *testing.T) {
	h := newTestAzHandler(t)

	// 1. Upload initial blob -> record etag1.
	putRes := doAzReq(h, http.MethodPut, "/e2e/testcontainer/meta-etag.txt", map[string]string{
		"x-ms-blob-type": "BlockBlob",
	}, []byte("hello-etag"))
	if putRes.Code != http.StatusCreated {
		t.Fatalf("PutBlob = %d body=%s", putRes.Code, putRes.Body.String())
	}
	etag1 := putRes.Header().Get("ETag")
	if etag1 == "" {
		t.Fatal("PutBlob returned empty ETag")
	}

	// 2. PUT ?comp=metadata with matching If-Match: etag1 -> 200 OK and rotated etag2 != etag1.
	metaRes1 := doAzReq(h, http.MethodPut, "/e2e/testcontainer/meta-etag.txt?comp=metadata", map[string]string{
		"If-Match":     etag1,
		"x-ms-meta-k1": "v1",
	}, nil)
	if metaRes1.Code != http.StatusOK {
		t.Fatalf("PUT ?comp=metadata with valid If-Match = %d body=%s", metaRes1.Code, metaRes1.Body.String())
	}
	etag2 := metaRes1.Header().Get("ETag")
	if etag2 == "" || etag2 == etag1 {
		t.Fatalf("PUT ?comp=metadata did not rotate ETag: etag1=%q etag2=%q", etag1, etag2)
	}

	// 3. Replaying PUT ?comp=metadata with stale etag1 MUST fail with 412 PreconditionFailed.
	staleRes := doAzReq(h, http.MethodPut, "/e2e/testcontainer/meta-etag.txt?comp=metadata", map[string]string{
		"If-Match":     etag1,
		"x-ms-meta-k1": "v2",
	}, nil)
	if staleRes.Code != http.StatusPreconditionFailed {
		t.Fatalf("PUT ?comp=metadata with stale If-Match = %d, want 412 (body=%s)", staleRes.Code, staleRes.Body.String())
	}

	// 4. HEAD, GET, GET ?comp=metadata, and ListBlobs all observe rotated etag2.
	headRes := doAzReq(h, http.MethodHead, "/e2e/testcontainer/meta-etag.txt", nil, nil)
	if headRes.Code != http.StatusOK || headRes.Header().Get("ETag") != etag2 {
		t.Fatalf("HeadBlob ETag = %q (status %d), want %q", headRes.Header().Get("ETag"), headRes.Code, etag2)
	}
	getMetaRes := doAzReq(h, http.MethodGet, "/e2e/testcontainer/meta-etag.txt?comp=metadata", nil, nil)
	if getMetaRes.Code != http.StatusOK || getMetaRes.Header().Get("ETag") != etag2 {
		t.Fatalf("GetBlobMetadata ETag = %q (status %d), want %q", getMetaRes.Header().Get("ETag"), getMetaRes.Code, etag2)
	}
	listRes := doAzReq(h, http.MethodGet, "/e2e/testcontainer?restype=container&comp=list", nil, nil)
	if listRes.Code != http.StatusOK || !strings.Contains(listRes.Body.String(), strings.Trim(etag2, `"`)) {
		t.Fatalf("ListBlobs missing rotated ETag %q in %s", etag2, listRes.Body.String())
	}

	// 5. PUT ?comp=metadata with etag2 succeeds and rotates again to etag3.
	metaRes2 := doAzReq(h, http.MethodPut, "/e2e/testcontainer/meta-etag.txt?comp=metadata", map[string]string{
		"If-Match":     etag2,
		"x-ms-meta-k1": "v3",
	}, nil)
	if metaRes2.Code != http.StatusOK {
		t.Fatalf("PUT ?comp=metadata with etag2 = %d body=%s", metaRes2.Code, metaRes2.Body.String())
	}
	etag3 := metaRes2.Header().Get("ETag")
	if etag3 == "" || etag3 == etag2 || etag3 == etag1 {
		t.Fatalf("second PUT ?comp=metadata failed to rotate ETag uniquely: etag1=%q etag2=%q etag3=%q", etag1, etag2, etag3)
	}
}

func TestAzBlobAppendAndPageBlobIfMatchOverwrite(t *testing.T) {
	// 1. AppendBlob overwrite with valid fresh Azure ETag (If-Match: "0x...") succeeds with 201; stale fails with 412.
	h := newTestAzHandler(t)
	createApp := doAzReq(h, http.MethodPut, "/e2e/testcontainer/app-ifmatch.log", map[string]string{
		"x-ms-blob-type": "AppendBlob",
	}, nil)
	if createApp.Code != http.StatusCreated {
		t.Fatalf("create AppendBlob = %d body=%s", createApp.Code, createApp.Body.String())
	}
	appETag1 := createApp.Header().Get("ETag")
	if appETag1 == "" {
		t.Fatal("AppendBlob PutBlob returned empty ETag")
	}

	badOverwrite := doAzReq(h, http.MethodPut, "/e2e/testcontainer/app-ifmatch.log", map[string]string{
		"x-ms-blob-type": "AppendBlob",
		"If-Match":       `"0xBADBADBAD"`,
	}, nil)
	if badOverwrite.Code != http.StatusPreconditionFailed {
		t.Fatalf("AppendBlob bogus If-Match = %d, want 412 (body=%s)", badOverwrite.Code, badOverwrite.Body.String())
	}

	okOverwrite := doAzReq(h, http.MethodPut, "/e2e/testcontainer/app-ifmatch.log", map[string]string{
		"x-ms-blob-type": "AppendBlob",
		"If-Match":       appETag1,
	}, nil)
	if okOverwrite.Code != http.StatusCreated {
		t.Fatalf("AppendBlob valid If-Match overwrite = %d, want 201 (body=%s)", okOverwrite.Code, okOverwrite.Body.String())
	}
	appETag2 := okOverwrite.Header().Get("ETag")
	if appETag2 == "" || appETag2 == appETag1 {
		t.Fatalf("AppendBlob overwrite did not issue new ETag: etag1=%q etag2=%q", appETag1, appETag2)
	}

	staleOverwrite := doAzReq(h, http.MethodPut, "/e2e/testcontainer/app-ifmatch.log", map[string]string{
		"x-ms-blob-type": "AppendBlob",
		"If-Match":       appETag1,
	}, nil)
	if staleOverwrite.Code != http.StatusPreconditionFailed {
		t.Fatalf("AppendBlob stale If-Match = %d, want 412 (body=%s)", staleOverwrite.Code, staleOverwrite.Body.String())
	}

	// 2. PageBlob overwrite with valid If-Match succeeds with 201; bogus/stale fails with 412.
	hp := newTestAzHandlerWithOptions(t, true)
	createPage := doAzReq(hp, http.MethodPut, "/e2e/testcontainer/page-ifmatch.vhd", map[string]string{
		"x-ms-blob-type":           "PageBlob",
		"x-ms-blob-content-length": "1024",
	}, nil)
	if createPage.Code != http.StatusCreated {
		t.Fatalf("create PageBlob = %d body=%s", createPage.Code, createPage.Body.String())
	}
	pageETag1 := createPage.Header().Get("ETag")
	if pageETag1 == "" {
		t.Fatal("PageBlob PutBlob returned empty ETag")
	}

	badPage := doAzReq(hp, http.MethodPut, "/e2e/testcontainer/page-ifmatch.vhd", map[string]string{
		"x-ms-blob-type":           "PageBlob",
		"x-ms-blob-content-length": "1024",
		"If-Match":                 `"0xBAD"`,
	}, nil)
	if badPage.Code != http.StatusPreconditionFailed {
		t.Fatalf("PageBlob bogus If-Match = %d, want 412", badPage.Code)
	}

	okPage := doAzReq(hp, http.MethodPut, "/e2e/testcontainer/page-ifmatch.vhd", map[string]string{
		"x-ms-blob-type":           "PageBlob",
		"x-ms-blob-content-length": "2048",
		"If-Match":                 pageETag1,
	}, nil)
	if okPage.Code != http.StatusCreated {
		t.Fatalf("PageBlob valid If-Match overwrite = %d, want 201 (body=%s)", okPage.Code, okPage.Body.String())
	}
	pageETag2 := okPage.Header().Get("ETag")
	if pageETag2 == "" || pageETag2 == pageETag1 {
		t.Fatalf("PageBlob overwrite did not issue new ETag: etag1=%q etag2=%q", pageETag1, pageETag2)
	}
}

func TestAzBlobSetTierAndTagsPreserveETagAndEnforcePreconditions(t *testing.T) {
	h := newTestAzHandler(t)

	putRes := doAzReq(h, http.MethodPut, "/e2e/testcontainer/tier-tags.bin", map[string]string{
		"x-ms-blob-type": "BlockBlob",
	}, []byte("tier-and-tags-body"))
	if putRes.Code != http.StatusCreated {
		t.Fatalf("PutBlob = %d body=%s", putRes.Code, putRes.Body.String())
	}
	etag1 := putRes.Header().Get("ETag")
	if etag1 == "" {
		t.Fatal("PutBlob returned empty ETag")
	}

	// 1. SetBlobTier rejects invalid If-Match with 412 PreconditionFailed.
	badTier := doAzReq(h, http.MethodPut, "/e2e/testcontainer/tier-tags.bin?comp=tier", map[string]string{
		"x-ms-access-tier": "Cool",
		"If-Match":         `"0xBADBAD"`,
	}, nil)
	if badTier.Code != http.StatusPreconditionFailed {
		t.Fatalf("SetBlobTier bogus If-Match = %d, want 412 (body=%s)", badTier.Code, badTier.Body.String())
	}

	// 2. SetBlobTier with valid If-Match succeeds (200) and preserves ETag (does NOT rotate).
	okTier := doAzReq(h, http.MethodPut, "/e2e/testcontainer/tier-tags.bin?comp=tier", map[string]string{
		"x-ms-access-tier": "Cool",
		"If-Match":         etag1,
	}, nil)
	if okTier.Code != http.StatusOK {
		t.Fatalf("SetBlobTier valid If-Match = %d, want 200 (body=%s)", okTier.Code, okTier.Body.String())
	}
	headAfterTier := doAzReq(h, http.MethodHead, "/e2e/testcontainer/tier-tags.bin", nil, nil)
	if headAfterTier.Code != http.StatusOK || headAfterTier.Header().Get("ETag") != etag1 {
		t.Fatalf("HEAD after SetBlobTier ETag = %q (status %d), want unchanged %q", headAfterTier.Header().Get("ETag"), headAfterTier.Code, etag1)
	}

	// 3. SetBlobTier enforces active lease checks.
	acq := doAzReq(h, http.MethodPut, "/e2e/testcontainer/tier-tags.bin?comp=lease", map[string]string{
		"x-ms-lease-action":   "acquire",
		"x-ms-lease-duration": "30",
	}, nil)
	if acq.Code != http.StatusCreated {
		t.Fatalf("acquire lease = %d", acq.Code)
	}
	leaseID := acq.Header().Get("X-Ms-Lease-Id")
	noLeaseTier := doAzReq(h, http.MethodPut, "/e2e/testcontainer/tier-tags.bin?comp=tier", map[string]string{
		"x-ms-access-tier": "Archive",
	}, nil)
	if noLeaseTier.Code != http.StatusPreconditionFailed || noLeaseTier.Header().Get("x-ms-error-code") != "LeaseIdMissing" {
		t.Fatalf("SetBlobTier without lease = (%d, %q), want 412 LeaseIdMissing", noLeaseTier.Code, noLeaseTier.Header().Get("x-ms-error-code"))
	}
	withLeaseTier := doAzReq(h, http.MethodPut, "/e2e/testcontainer/tier-tags.bin?comp=tier", map[string]string{
		"x-ms-access-tier": "Hot",
		"x-ms-lease-id":    leaseID,
		"If-Match":         etag1,
	}, nil)
	if withLeaseTier.Code != http.StatusOK {
		t.Fatalf("SetBlobTier with lease = %d body=%s", withLeaseTier.Code, withLeaseTier.Body.String())
	}
	_ = doAzReq(h, http.MethodPut, "/e2e/testcontainer/tier-tags.bin?comp=lease", map[string]string{
		"x-ms-lease-action": "release",
		"x-ms-lease-id":     leaseID,
	}, nil)

	// 4. SetBlobTags rejects invalid If-Match with 412, succeeds on valid If-Match, and preserves ETag.
	tagsXML := []byte(`<Tags><TagSet><Tag><Key>env</Key><Value>prod</Value></Tag></TagSet></Tags>`)
	badTags := doAzReq(h, http.MethodPut, "/e2e/testcontainer/tier-tags.bin?comp=tags", map[string]string{
		"If-Match": `"0xBADBAD"`,
	}, tagsXML)
	if badTags.Code != http.StatusPreconditionFailed {
		t.Fatalf("SetBlobTags bogus If-Match = %d, want 412 (body=%s)", badTags.Code, badTags.Body.String())
	}
	okTags := doAzReq(h, http.MethodPut, "/e2e/testcontainer/tier-tags.bin?comp=tags", map[string]string{
		"If-Match": etag1,
	}, tagsXML)
	if okTags.Code != http.StatusNoContent {
		t.Fatalf("SetBlobTags valid If-Match = %d, want 204 (body=%s)", okTags.Code, okTags.Body.String())
	}
	headAfterTags := doAzReq(h, http.MethodHead, "/e2e/testcontainer/tier-tags.bin", nil, nil)
	if headAfterTags.Code != http.StatusOK || headAfterTags.Header().Get("ETag") != etag1 {
		t.Fatalf("HEAD after SetBlobTags ETag = %q (status %d), want unchanged %q", headAfterTags.Header().Get("ETag"), headAfterTags.Code, etag1)
	}

	// 5. PUT ?comp=metadata and PUT ?comp=properties continue to rotate ETag.
	metaRes := doAzReq(h, http.MethodPut, "/e2e/testcontainer/tier-tags.bin?comp=metadata", map[string]string{
		"If-Match":     etag1,
		"x-ms-meta-k1": "v1",
	}, nil)
	if metaRes.Code != http.StatusOK {
		t.Fatalf("PUT ?comp=metadata = %d body=%s", metaRes.Code, metaRes.Body.String())
	}
	etag2 := metaRes.Header().Get("ETag")
	if etag2 == "" || etag2 == etag1 {
		t.Fatalf("PUT ?comp=metadata failed to rotate ETag: etag1=%q etag2=%q", etag1, etag2)
	}
	propRes := doAzReq(h, http.MethodPut, "/e2e/testcontainer/tier-tags.bin?comp=properties", map[string]string{
		"If-Match":                etag2,
		"x-ms-blob-cache-control": "max-age=60",
	}, nil)
	if propRes.Code != http.StatusOK {
		t.Fatalf("PUT ?comp=properties = %d body=%s", propRes.Code, propRes.Body.String())
	}
	etag3 := propRes.Header().Get("ETag")
	if etag3 == "" || etag3 == etag2 {
		t.Fatalf("PUT ?comp=properties failed to rotate ETag: etag2=%q etag3=%q", etag2, etag3)
	}
}

func TestAzBlobPutMetadataAndHeadRoundTripWithLiveGCSMock(t *testing.T) {
	type storedObj struct {
		body         []byte
		contentType  string
		storageClass string
		generation   int64
		metagen      int64
		metadata     map[string]string
	}
	var (
		mu         sync.Mutex
		objects    = map[string]*storedObj{}
		failPatch  int
		failUpload int
		sawSCInPat bool
	)

	gcsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		switch {
		case p == "/storage/v1/b/checkpoints" && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "checkpoints", "timeCreated": "2026-01-01T00:00:00Z"})

		case p == "/upload/storage/v1/b/checkpoints/o" && r.Method == http.MethodPost:
			mu.Lock()
			if failUpload != 0 {
				code := failUpload
				failUpload = 0
				mu.Unlock()
				w.WriteHeader(code)
				_, _ = fmt.Fprintf(w, `{"error":{"code":%d}}`, code)
				return
			}
			mu.Unlock()

			name := r.URL.Query().Get("name")
			contentType := "application/octet-stream"
			storageClass := "STANDARD"
			metadata := map[string]string{}
			var body []byte

			if r.URL.Query().Get("uploadType") == "multipart" {
				_, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
				if err != nil {
					w.WriteHeader(http.StatusBadRequest)
					_, _ = fmt.Fprintf(w, `{"error":{"code":400,"message":%q}}`, err.Error())
					return
				}
				mr := multipart.NewReader(r.Body, params["boundary"])
				metaPart, err := mr.NextPart()
				if err != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				var metaDoc struct {
					Name         string            `json:"name"`
					ContentType  string            `json:"contentType"`
					StorageClass string            `json:"storageClass"`
					Metadata     map[string]string `json:"metadata"`
				}
				if err := json.NewDecoder(metaPart).Decode(&metaDoc); err != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				_ = metaPart.Close()
				if metaDoc.Name != "" {
					name = metaDoc.Name
				}
				if metaDoc.ContentType != "" {
					contentType = metaDoc.ContentType
				}
				if metaDoc.StorageClass != "" {
					storageClass = metaDoc.StorageClass
				}
				for k, v := range metaDoc.Metadata {
					metadata[k] = v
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

			mu.Lock()
			objects[name] = &storedObj{
				body:         body,
				contentType:  contentType,
				storageClass: storageClass,
				generation:   100,
				metagen:      1,
				metadata:     metadata,
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "checkpoints",
				"name":           name,
				"generation":     "100",
				"metageneration": "1",
				"size":           fmt.Sprintf("%d", len(body)),
				"contentType":    contentType,
				"storageClass":   storageClass,
				"metadata":       metadata,
			})

		case strings.HasPrefix(p, "/storage/v1/b/checkpoints/o/") && r.Method == http.MethodPatch:
			name := strings.TrimPrefix(p, "/storage/v1/b/checkpoints/o/")
			raw, _ := io.ReadAll(r.Body)
			var top map[string]json.RawMessage
			_ = json.Unmarshal(raw, &top)
			if _, hasSC := top["storageClass"]; hasSC {
				mu.Lock()
				sawSCInPat = true
				mu.Unlock()
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":{"code":400,"message":"storageClass immutable"}}`))
				return
			}
			mu.Lock()
			if failPatch != 0 {
				code := failPatch
				failPatch = 0
				mu.Unlock()
				w.WriteHeader(code)
				_, _ = fmt.Fprintf(w, `{"error":{"code":%d}}`, code)
				return
			}
			obj, ok := objects[name]
			if !ok {
				mu.Unlock()
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if metaRaw, hasMeta := top["metadata"]; hasMeta {
				var mp map[string]json.RawMessage
				if json.Unmarshal(metaRaw, &mp) == nil {
					for k, v := range mp {
						if string(v) == "null" {
							delete(obj.metadata, k)
						} else {
							var sv string
							if json.Unmarshal(v, &sv) == nil {
								obj.metadata[k] = sv
							}
						}
					}
				}
			}
			obj.metagen++
			resp := map[string]any{
				"bucket":         "checkpoints",
				"name":           name,
				"generation":     fmt.Sprintf("%d", obj.generation),
				"metageneration": fmt.Sprintf("%d", obj.metagen),
				"size":           fmt.Sprintf("%d", len(obj.body)),
				"contentType":    obj.contentType,
				"storageClass":   obj.storageClass,
				"metadata":       obj.metadata,
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(resp)

		case strings.HasPrefix(p, "/storage/v1/b/checkpoints/o/") && r.Method == http.MethodGet:
			name := strings.TrimPrefix(p, "/storage/v1/b/checkpoints/o/")
			mu.Lock()
			obj, ok := objects[name]
			var resp map[string]any
			if ok {
				resp = map[string]any{
					"bucket":         "checkpoints",
					"name":           name,
					"generation":     fmt.Sprintf("%d", obj.generation),
					"metageneration": fmt.Sprintf("%d", obj.metagen),
					"size":           fmt.Sprintf("%d", len(obj.body)),
					"contentType":    obj.contentType,
					"storageClass":   obj.storageClass,
					"metadata":       obj.metadata,
				}
			}
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(resp)

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer gcsSrv.Close()

	store := gcsstore.NewHTTPEmulatorBackend(gcsSrv.URL, "test-proj", nil)
	deriver, err := auth.NewHMACUDKDeriver(nil)
	if err != nil {
		t.Fatal(err)
	}
	h := NewHandler(HandlerOptions{
		Store:       store,
		AccountName: "e2e",
		UDKDeriver:  deriver,
	})

	// 1. PutBlob with initial metadata -> 201 Created.
	putRes := doAzReq(h, http.MethodPut, "/e2e/checkpoints/partition-0", map[string]string{
		"x-ms-blob-type":  "BlockBlob",
		"x-ms-meta-stale": "old",
	}, []byte("checkpoint-init"))
	if putRes.Code != http.StatusCreated {
		t.Fatalf("PutBlob = %d body=%s", putRes.Code, putRes.Body.String())
	}
	etag1 := putRes.Header().Get("ETag")

	// 2. Acquire lease -> PUT ?comp=metadata with If-Match + lease -> 200 OK.
	acq := doAzReq(h, http.MethodPut, "/e2e/checkpoints/partition-0?comp=lease", map[string]string{
		"x-ms-lease-action":   "acquire",
		"x-ms-lease-duration": "30",
	}, nil)
	if acq.Code != http.StatusCreated {
		t.Fatalf("Lease acquire = %d body=%s", acq.Code, acq.Body.String())
	}
	leaseID := acq.Header().Get("X-Ms-Lease-Id")

	metaRes := doAzReq(h, http.MethodPut, "/e2e/checkpoints/partition-0?comp=metadata", map[string]string{
		"If-Match":                 etag1,
		"x-ms-lease-id":            leaseID,
		"x-ms-meta-offset":         "42",
		"x-ms-meta-sequencenumber": "7",
	}, nil)
	if metaRes.Code != http.StatusOK {
		t.Fatalf("PUT ?comp=metadata = %d body=%s", metaRes.Code, metaRes.Body.String())
	}

	// 3. HEAD returns x-ms-meta-offset=42, x-ms-meta-sequencenumber=7, and old stale key is gone.
	headRes := doAzReq(h, http.MethodHead, "/e2e/checkpoints/partition-0", nil, nil)
	if headRes.Code != http.StatusOK {
		t.Fatalf("HEAD = %d", headRes.Code)
	}
	if got := headRes.Header().Get("x-ms-meta-offset"); got != "42" {
		t.Fatalf("x-ms-meta-offset = %q, want %q", got, "42")
	}
	if got := headRes.Header().Get("x-ms-meta-sequencenumber"); got != "7" {
		t.Fatalf("x-ms-meta-sequencenumber = %q, want %q", got, "7")
	}
	if got := headRes.Header().Get("x-ms-meta-stale"); got != "" {
		t.Fatalf("expected removed x-ms-meta-stale to be empty, got %q", got)
	}
	mu.Lock()
	sawSC := sawSCInPat
	mu.Unlock()
	if sawSC {
		t.Fatal("PATCH unexpectedly contained storageClass")
	}

	// 4. Error propagation: GCS PATCH 412 surfaces as 412 ConditionNotMet, and PutBlob PATCH 400 fails (never 201).
	etag2 := headRes.Header().Get("ETag")
	mu.Lock()
	failPatch = http.StatusPreconditionFailed
	mu.Unlock()
	errMeta := doAzReq(h, http.MethodPut, "/e2e/checkpoints/partition-0?comp=metadata", map[string]string{
		"If-Match":         etag2,
		"x-ms-lease-id":    leaseID,
		"x-ms-meta-offset": "43",
	}, nil)
	if errMeta.Code != http.StatusPreconditionFailed {
		t.Fatalf("PUT ?comp=metadata when GCS PATCH returns 412 = %d, want 412 (body=%s)", errMeta.Code, errMeta.Body.String())
	}

	mu.Lock()
	failUpload = http.StatusBadRequest
	failPatch = http.StatusBadRequest
	mu.Unlock()
	errPut := doAzReq(h, http.MethodPut, "/e2e/checkpoints/partition-err", map[string]string{
		"x-ms-blob-type":   "BlockBlob",
		"x-ms-meta-offset": "1",
	}, []byte("err"))
	mu.Lock()
	failUpload = 0
	failPatch = 0
	mu.Unlock()
	if errPut.Code < 400 {
		t.Fatalf("PutBlob when GCS upload/PATCH returns 400 = %d, want >= 400", errPut.Code)
	}
}

type failingStoreBackend struct {
	gcsstore.Backend
	putErr error
}

func (f *failingStoreBackend) PutObject(_ context.Context, _ gcsstore.PutObjectInput) (gcsstore.ObjectMetadata, error) {
	return gcsstore.ObjectMetadata{}, f.putErr
}

func TestAzBlobWriteStoreErrAccessDeniedAndInternalLogging(t *testing.T) {
	var logBuf bytes.Buffer
	prevLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logBuf, nil)))
	t.Cleanup(func() { slog.SetDefault(prevLogger) })

	deriver, err := auth.NewHMACUDKDeriver(nil)
	if err != nil {
		t.Fatal(err)
	}
	mem := gcsstore.NewMemoryBackend()
	if _, err := mem.CreateBucket(context.Background(), "testcontainer", false); err != nil {
		t.Fatal(err)
	}

	stub := &failingStoreBackend{
		Backend: mem,
		putErr:  fmt.Errorf("%w: {\"error\":{\"code\":403,\"message\":\"storage.objects.update denied\"}}", gcsstore.ErrAccessDenied),
	}
	h := NewHandler(HandlerOptions{
		Store:       stub,
		AccountName: "e2e",
		UDKDeriver:  deriver,
	})

	rrDenied := doAzReq(h, http.MethodPut, "/e2e/testcontainer/denied.txt", map[string]string{
		"x-ms-blob-type": "BlockBlob",
	}, []byte("hello"))
	if rrDenied.Code != http.StatusForbidden {
		t.Fatalf("ErrAccessDenied status = %d, want 403 (body=%s)", rrDenied.Code, rrDenied.Body.String())
	}
	if got := rrDenied.Header().Get("x-ms-error-code"); got != "AuthorizationFailure" {
		t.Fatalf("x-ms-error-code = %q, want AuthorizationFailure", got)
	}
	if got := rrDenied.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginGCPIAM) {
		t.Fatalf("X-Bridge-Error-Origin = %q, want %q", got, errmap.OriginGCPIAM)
	}
	if !strings.Contains(rrDenied.Body.String(), "AuthorizationFailure") {
		t.Fatalf("expected AuthorizationFailure XML body, got %s", rrDenied.Body.String())
	}
	if !strings.Contains(logBuf.String(), "storage.objects.update denied") {
		t.Fatalf("expected slog.Warn to log upstream ErrAccessDenied detail, got %q", logBuf.String())
	}

	logBuf.Reset()
	stub.putErr = errors.New("unexpected gcs 502 upstream gateway error")
	rrInt := doAzReq(h, http.MethodPut, "/e2e/testcontainer/internal.txt", map[string]string{
		"x-ms-blob-type": "BlockBlob",
	}, []byte("hello"))
	if rrInt.Code != http.StatusInternalServerError {
		t.Fatalf("default error status = %d, want 500 (body=%s)", rrInt.Code, rrInt.Body.String())
	}
	if !strings.Contains(logBuf.String(), "unexpected gcs 502 upstream gateway error") {
		t.Fatalf("expected slog.Warn to log internal storage error detail, got %q", logBuf.String())
	}
}

func TestAzBlobPutBlobIfNoneMatchStarSendsIfGenerationMatchZeroAndHandlesRace(t *testing.T) {
	type storedObj struct {
		body []byte
		gen  int64
	}
	var (
		mu             sync.Mutex
		objects        = map[string]*storedObj{}
		uploadQueries  []string
		injectRaceOnce bool
	)

	gcsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		switch {
		case p == "/storage/v1/b/testcontainer" && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "testcontainer", "timeCreated": "2026-01-01T00:00:00Z"})

		case strings.HasPrefix(p, "/storage/v1/b/testcontainer/o/") && r.Method == http.MethodGet:
			name := strings.TrimPrefix(p, "/storage/v1/b/testcontainer/o/")
			mu.Lock()
			obj, ok := objects[name]
			var bodyLen int
			var gen int64
			if ok {
				bodyLen = len(obj.body)
				gen = obj.gen
			}
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "testcontainer",
				"name":           name,
				"generation":     fmt.Sprintf("%d", gen),
				"metageneration": "1",
				"size":           fmt.Sprintf("%d", bodyLen),
				"contentType":    "application/octet-stream",
				"storageClass":   "STANDARD",
			})

		case p == "/upload/storage/v1/b/testcontainer/o" && r.Method == http.MethodPost:
			mu.Lock()
			uploadQueries = append(uploadQueries, r.URL.RawQuery)
			race := injectRaceOnce
			if race {
				injectRaceOnce = false
				objects["race-blob.bin"] = &storedObj{body: []byte("winner"), gen: 201}
			}
			mu.Unlock()

			if r.URL.Query().Get("uploadType") != "multipart" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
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
			var metaDoc struct {
				Name     string            `json:"name"`
				Metadata map[string]string `json:"metadata"`
			}
			if err := json.NewDecoder(metaPart).Decode(&metaDoc); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			_ = metaPart.Close()
			dataPart, err := mr.NextPart()
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			data, _ := io.ReadAll(dataPart)
			_ = dataPart.Close()

			ifGen := r.URL.Query().Get("ifGenerationMatch")
			mu.Lock()
			_, exists := objects[metaDoc.Name]
			if ifGen == "0" && exists {
				mu.Unlock()
				w.WriteHeader(http.StatusPreconditionFailed)
				_, _ = w.Write([]byte(`{"error":{"code":412,"message":"Precondition failed"}}`))
				return
			}
			objects[metaDoc.Name] = &storedObj{body: data, gen: 101}
			mu.Unlock()

			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "testcontainer",
				"name":           metaDoc.Name,
				"generation":     "101",
				"metageneration": "1",
				"size":           fmt.Sprintf("%d", len(data)),
				"contentType":    "application/octet-stream",
				"storageClass":   "STANDARD",
			})

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer gcsSrv.Close()

	store := gcsstore.NewHTTPEmulatorBackend(gcsSrv.URL, "test-proj", nil)
	deriver, err := auth.NewHMACUDKDeriver(nil)
	if err != nil {
		t.Fatal(err)
	}
	h := NewHandler(HandlerOptions{
		Store:       store,
		AccountName: "e2e",
		UDKDeriver:  deriver,
	})

	// 1. PutBlob with If-None-Match: * on absent blob sends uploadType=multipart&ifGenerationMatch=0 and returns 201.
	res1 := doAzReq(h, http.MethodPut, "/e2e/testcontainer/create-once.bin", map[string]string{
		"x-ms-blob-type": "BlockBlob",
		"If-None-Match":  "*",
	}, []byte("first-writer"))
	if res1.Code != http.StatusCreated {
		t.Fatalf("PutBlob If-None-Match:* on absent blob = %d, want 201 (body=%s)", res1.Code, res1.Body.String())
	}
	mu.Lock()
	q1 := append([]string(nil), uploadQueries...)
	uploadQueries = nil
	mu.Unlock()
	if len(q1) != 1 || !strings.Contains(q1[0], "uploadType=multipart") || !strings.Contains(q1[0], "ifGenerationMatch=0") {
		t.Fatalf("expected uploadType=multipart&ifGenerationMatch=0, got queries=%v", q1)
	}

	// 2. Concurrent race: HeadObject returns 404, another writer creates race-blob.bin before POST /upload -> GCS returns 412 -> azblob returns 412 ConditionNotMet (never 201).
	mu.Lock()
	injectRaceOnce = true
	mu.Unlock()
	resRace := doAzReq(h, http.MethodPut, "/e2e/testcontainer/race-blob.bin", map[string]string{
		"x-ms-blob-type": "BlockBlob",
		"If-None-Match":  "*",
	}, []byte("loser"))
	if resRace.Code != http.StatusPreconditionFailed || resRace.Header().Get("x-ms-error-code") != "ConditionNotMet" {
		t.Fatalf("PutBlob If-None-Match:* concurrent race = (%d, %q), want 412 ConditionNotMet (body=%s)",
			resRace.Code, resRace.Header().Get("x-ms-error-code"), resRace.Body.String())
	}
	mu.Lock()
	qRace := append([]string(nil), uploadQueries...)
	uploadQueries = nil
	raceBody := append([]byte(nil), objects["race-blob.bin"].body...)
	mu.Unlock()
	if len(qRace) != 1 || !strings.Contains(qRace[0], "ifGenerationMatch=0") {
		t.Fatalf("expected race upload to carry ifGenerationMatch=0, got queries=%v", qRace)
	}
	if string(raceBody) != "winner" {
		t.Fatalf("concurrent race overwrote winner object: got %q, want %q", string(raceBody), "winner")
	}

	// 3. PutBlob with If-Match still works with BypassPrecondition and does NOT send ifGenerationMatch=0.
	etag1 := res1.Header().Get("ETag")
	resOverwrite := doAzReq(h, http.MethodPut, "/e2e/testcontainer/create-once.bin", map[string]string{
		"x-ms-blob-type": "BlockBlob",
		"If-Match":       etag1,
	}, []byte("second-writer"))
	if resOverwrite.Code != http.StatusCreated {
		t.Fatalf("PutBlob If-Match overwrite = %d, want 201 (body=%s)", resOverwrite.Code, resOverwrite.Body.String())
	}
	mu.Lock()
	qOw := append([]string(nil), uploadQueries...)
	mu.Unlock()
	if len(qOw) != 1 || strings.Contains(qOw[0], "ifGenerationMatch=0") {
		t.Fatalf("If-Match overwrite unexpectedly sent ifGenerationMatch=0: %v", qOw)
	}
}

func TestAzBlobPutBlockListIfNoneMatchStarSendsIfGenerationMatchZeroAndHandlesRace(t *testing.T) {
	type storedObj struct {
		body    []byte
		gen     int64
		metagen int64
		meta    map[string]string
	}
	var (
		mu             sync.Mutex
		objects        = map[string]*storedObj{}
		composeQueries []string
		raceBlobTarget string
	)

	gcsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		switch {
		case p == "/storage/v1/b/testcontainer" && r.Method == http.MethodGet:
			_ = json.NewEncoder(w).Encode(map[string]any{"name": "testcontainer", "timeCreated": "2026-01-01T00:00:00Z"})

		case p == "/upload/storage/v1/b/testcontainer/o" && r.Method == http.MethodPost:
			if r.URL.Query().Get("uploadType") != "multipart" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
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
			var metaDoc struct {
				Name     string            `json:"name"`
				Metadata map[string]string `json:"metadata"`
			}
			if err := json.NewDecoder(metaPart).Decode(&metaDoc); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			_ = metaPart.Close()
			dataPart, err := mr.NextPart()
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			data, _ := io.ReadAll(dataPart)
			_ = dataPart.Close()

			mu.Lock()
			objects[metaDoc.Name] = &storedObj{body: data, gen: 101, metagen: 1, meta: metaDoc.Metadata}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "testcontainer",
				"name":           metaDoc.Name,
				"generation":     "101",
				"metageneration": "1",
				"size":           fmt.Sprintf("%d", len(data)),
				"contentType":    "application/octet-stream",
				"storageClass":   "STANDARD",
			})

		case strings.HasPrefix(p, "/storage/v1/b/testcontainer/o/") && strings.HasSuffix(p, "/compose") && r.Method == http.MethodPost:
			dest := strings.TrimSuffix(strings.TrimPrefix(p, "/storage/v1/b/testcontainer/o/"), "/compose")
			var req struct {
				SourceObjects []struct {
					Name string `json:"name"`
				} `json:"sourceObjects"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)

			mu.Lock()
			composeQueries = append(composeQueries, r.URL.Path+"?"+r.URL.RawQuery)
			if r.URL.Query().Get("ifGenerationMatch") == "0" {
				if _, exists := objects[dest]; exists {
					mu.Unlock()
					w.WriteHeader(http.StatusPreconditionFailed)
					_, _ = w.Write([]byte(`{"error":{"code":412,"message":"Precondition failed"}}`))
					return
				}
			}
			var buf bytes.Buffer
			for _, src := range req.SourceObjects {
				if obj, ok := objects[src.Name]; ok {
					buf.Write(obj.body)
				}
			}
			objects[dest] = &storedObj{body: buf.Bytes(), gen: 202, metagen: 1}
			sizeStr := fmt.Sprintf("%d", buf.Len())
			mu.Unlock()

			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "testcontainer",
				"name":           dest,
				"generation":     "202",
				"metageneration": "1",
				"size":           sizeStr,
				"contentType":    "application/octet-stream",
				"storageClass":   "STANDARD",
			})

		case strings.HasPrefix(p, "/storage/v1/b/testcontainer/o/") && r.Method == http.MethodGet:
			name := strings.TrimPrefix(p, "/storage/v1/b/testcontainer/o/")
			mu.Lock()
			obj, ok := objects[name]
			if !ok && raceBlobTarget == name {
				// Simulate a concurrent writer creating the blob right after HeadObject observes 404.
				raceBlobTarget = ""
				objects[name] = &storedObj{body: []byte("concurrent-winner"), gen: 303, metagen: 1}
			}
			var body []byte
			var gen, metagen int64
			var metaCopy map[string]string
			if ok {
				body = append([]byte(nil), obj.body...)
				gen = obj.gen
				metagen = obj.metagen
				if len(obj.meta) > 0 {
					metaCopy = make(map[string]string, len(obj.meta))
					for k, v := range obj.meta {
						metaCopy[k] = v
					}
				}
			}
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if r.URL.Query().Get("alt") == "media" {
				w.Header().Set("Content-Type", "application/octet-stream")
				_, _ = w.Write(body)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "testcontainer",
				"name":           name,
				"generation":     fmt.Sprintf("%d", gen),
				"metageneration": fmt.Sprintf("%d", metagen),
				"size":           fmt.Sprintf("%d", len(body)),
				"contentType":    "application/octet-stream",
				"storageClass":   "STANDARD",
				"metadata":       metaCopy,
			})

		case strings.HasPrefix(p, "/storage/v1/b/testcontainer/o/") && r.Method == http.MethodPatch:
			name := strings.TrimPrefix(p, "/storage/v1/b/testcontainer/o/")
			var patch struct {
				Metadata map[string]*string `json:"metadata"`
			}
			_ = json.NewDecoder(r.Body).Decode(&patch)
			mu.Lock()
			obj, ok := objects[name]
			var size int
			var gen, metagen int64
			var metaCopy map[string]string
			if ok {
				if obj.meta == nil {
					obj.meta = map[string]string{}
				}
				for k, v := range patch.Metadata {
					if v == nil {
						delete(obj.meta, k)
					} else {
						obj.meta[k] = *v
					}
				}
				obj.metagen++
				size = len(obj.body)
				gen = obj.gen
				metagen = obj.metagen
				if len(obj.meta) > 0 {
					metaCopy = make(map[string]string, len(obj.meta))
					for k, v := range obj.meta {
						metaCopy[k] = v
					}
				}
			}
			mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"bucket":         "testcontainer",
				"name":           name,
				"generation":     fmt.Sprintf("%d", gen),
				"metageneration": fmt.Sprintf("%d", metagen),
				"size":           fmt.Sprintf("%d", size),
				"contentType":    "application/octet-stream",
				"storageClass":   "STANDARD",
				"metadata":       metaCopy,
			})

		case p == "/storage/v1/b/testcontainer/o" && r.Method == http.MethodGet:
			prefix := r.URL.Query().Get("prefix")
			mu.Lock()
			var items []map[string]any
			for name, obj := range objects {
				if prefix != "" && !strings.HasPrefix(name, prefix) {
					continue
				}
				items = append(items, map[string]any{
					"bucket":         "testcontainer",
					"name":           name,
					"generation":     fmt.Sprintf("%d", obj.gen),
					"metageneration": fmt.Sprintf("%d", obj.metagen),
					"size":           fmt.Sprintf("%d", len(obj.body)),
					"contentType":    "application/octet-stream",
					"storageClass":   "STANDARD",
					"metadata":       obj.meta,
				})
			}
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})

		case strings.HasPrefix(p, "/storage/v1/b/testcontainer/o/") && strings.Contains(p, "/copyTo/b/testcontainer/o/") && r.Method == http.MethodPost:
			rest := strings.TrimPrefix(p, "/storage/v1/b/testcontainer/o/")
			parts := strings.SplitN(rest, "/copyTo/b/testcontainer/o/", 2)
			srcName, dstName := parts[0], parts[1]
			mu.Lock()
			src, ok := objects[srcName]
			if ok {
				var metaCopy map[string]string
				if len(src.meta) > 0 {
					metaCopy = make(map[string]string, len(src.meta))
					for k, v := range src.meta {
						metaCopy[k] = v
					}
				}
				dst := &storedObj{
					body:    append([]byte(nil), src.body...),
					gen:     src.gen + 1,
					metagen: 1,
					meta:    metaCopy,
				}
				objects[dstName] = dst
				mu.Unlock()
				_ = json.NewEncoder(w).Encode(map[string]any{
					"bucket":         "testcontainer",
					"name":           dstName,
					"generation":     fmt.Sprintf("%d", dst.gen),
					"metageneration": fmt.Sprintf("%d", dst.metagen),
					"size":           fmt.Sprintf("%d", len(dst.body)),
					"contentType":    "application/octet-stream",
					"storageClass":   "STANDARD",
					"metadata":       dst.meta,
				})
				return
			}
			mu.Unlock()
			w.WriteHeader(http.StatusNotFound)

		case strings.HasPrefix(p, "/storage/v1/b/testcontainer/o/") && r.Method == http.MethodDelete:
			name := strings.TrimPrefix(p, "/storage/v1/b/testcontainer/o/")
			mu.Lock()
			delete(objects, name)
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer gcsSrv.Close()

	store := gcsstore.NewHTTPEmulatorBackend(gcsSrv.URL, "test-proj", nil)
	deriver, err := auth.NewHMACUDKDeriver(nil)
	if err != nil {
		t.Fatal(err)
	}
	h := NewHandler(HandlerOptions{
		Store:       store,
		AccountName: "e2e",
		UDKDeriver:  deriver,
	})

	blockID := base64.StdEncoding.EncodeToString([]byte("blk0"))
	blockListXML := []byte(fmt.Sprintf(`<BlockList><Latest>%s</Latest></BlockList>`, blockID))

	// 1. Non-empty PutBlockList with If-None-Match: * on absent blob sends POST .../compose?ifGenerationMatch=0 and returns 201.
	pb := doAzReq(h, http.MethodPut, "/e2e/testcontainer/composed-once.bin?comp=block&blockid="+blockID, nil, []byte("chunk-data"))
	if pb.Code != http.StatusCreated {
		t.Fatalf("PutBlock = %d body=%s", pb.Code, pb.Body.String())
	}
	pbl := doAzReq(h, http.MethodPut, "/e2e/testcontainer/composed-once.bin?comp=blocklist", map[string]string{
		"If-None-Match": "*",
	}, blockListXML)
	if pbl.Code != http.StatusCreated {
		t.Fatalf("PutBlockList If-None-Match:* = %d, want 201 (body=%s)", pbl.Code, pbl.Body.String())
	}
	mu.Lock()
	cq1 := append([]string(nil), composeQueries...)
	composeQueries = nil
	mu.Unlock()
	if len(cq1) != 1 || cq1[0] != "/storage/v1/b/testcontainer/o/composed-once.bin/compose?ifGenerationMatch=0" {
		t.Fatalf("expected compose with ?ifGenerationMatch=0, got %v", cq1)
	}

	// 2. Concurrent TOCTOU race: HeadObject returns 404, concurrent writer creates blob before /compose ->
	// /compose?ifGenerationMatch=0 returns 412 -> azblob returns 412 ConditionNotMet without overwriting.
	pbRace := doAzReq(h, http.MethodPut, "/e2e/testcontainer/race-blocklist.bin?comp=block&blockid="+blockID, nil, []byte("loser-chunk"))
	if pbRace.Code != http.StatusCreated {
		t.Fatalf("PutBlock race = %d body=%s", pbRace.Code, pbRace.Body.String())
	}
	mu.Lock()
	raceBlobTarget = "race-blocklist.bin"
	mu.Unlock()
	pblRace := doAzReq(h, http.MethodPut, "/e2e/testcontainer/race-blocklist.bin?comp=blocklist", map[string]string{
		"If-None-Match": "*",
	}, blockListXML)
	if pblRace.Code != http.StatusPreconditionFailed || pblRace.Header().Get("x-ms-error-code") != "ConditionNotMet" {
		t.Fatalf("PutBlockList race = (%d, %q), want 412 ConditionNotMet (body=%s)",
			pblRace.Code, pblRace.Header().Get("x-ms-error-code"), pblRace.Body.String())
	}
	mu.Lock()
	cqRace := append([]string(nil), composeQueries...)
	composeQueries = nil
	winnerBody := append([]byte(nil), objects["race-blocklist.bin"].body...)
	mu.Unlock()
	if len(cqRace) != 1 || cqRace[0] != "/storage/v1/b/testcontainer/o/race-blocklist.bin/compose?ifGenerationMatch=0" {
		t.Fatalf("expected race compose with ?ifGenerationMatch=0, got %v", cqRace)
	}
	if string(winnerBody) != "concurrent-winner" {
		t.Fatalf("PutBlockList race overwrote winner data: got %q, want %q", string(winnerBody), "concurrent-winner")
	}

	// 3. Normal non-empty PutBlockList with If-Match does NOT send ?ifGenerationMatch=0 and succeeds.
	pbOw := doAzReq(h, http.MethodPut, "/e2e/testcontainer/composed-once.bin?comp=block&blockid="+blockID, nil, []byte("chunk-v2"))
	if pbOw.Code != http.StatusCreated {
		t.Fatalf("PutBlock overwrite = %d body=%s", pbOw.Code, pbOw.Body.String())
	}
	pblOw := doAzReq(h, http.MethodPut, "/e2e/testcontainer/composed-once.bin?comp=blocklist", map[string]string{
		"If-Match": pbl.Header().Get("ETag"),
	}, blockListXML)
	if pblOw.Code != http.StatusCreated {
		t.Fatalf("PutBlockList If-Match overwrite = %d, want 201 (body=%s)", pblOw.Code, pblOw.Body.String())
	}
	mu.Lock()
	cqOw := append([]string(nil), composeQueries...)
	mu.Unlock()
	if len(cqOw) != 1 || strings.Contains(cqOw[0], "ifGenerationMatch=0") {
		t.Fatalf("If-Match PutBlockList unexpectedly sent ifGenerationMatch=0: %v", cqOw)
	}
}

func TestAzBlobGetAccountProperties(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	store := gcsstore.NewMemoryBackend()
	if _, err := store.CreateBucket(context.Background(), "testcontainer", false); err != nil {
		t.Fatal(err)
	}
	deriver, err := auth.NewHMACUDKDeriver(bytes.Repeat([]byte{0x61}, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer deriver.Close()

	h := NewHandler(HandlerOptions{
		Store:       store,
		AccountName: "e2e",
		UDKDeriver:  deriver,
		Clock:       func() time.Time { return now },
	})

	// 1. Account-level GET /{acct}?restype=account&comp=properties and GET /?restype=account&comp=properties return 200 OK with HNS/SKU headers.
	for _, target := range []string{
		"/e2e?restype=account&comp=properties",
		"/?restype=account&comp=properties",
		"/e2e/testcontainer?restype=account&comp=properties",
	} {
		rr := doAzReq(h, http.MethodGet, target, nil, nil)
		if rr.Code != http.StatusOK {
			t.Fatalf("GET %s = %d, want 200 (body=%s)", target, rr.Code, rr.Body.String())
		}
		if got := rr.Header().Get("x-ms-account-kind"); got != "StorageV2" {
			t.Fatalf("GET %s x-ms-account-kind = %q, want StorageV2", target, got)
		}
		if got := rr.Header().Get("x-ms-sku-name"); got != "Standard_LRS" {
			t.Fatalf("GET %s x-ms-sku-name = %q, want Standard_LRS", target, got)
		}
		if got := rr.Header().Get("x-ms-is-hns-enabled"); got != "false" {
			t.Fatalf("GET %s x-ms-is-hns-enabled = %q, want false", target, got)
		}
		if rr.Body.Len() != 0 {
			t.Fatalf("GET %s expected empty body, got %q", target, rr.Body.String())
		}
	}

	// 2. OperationClassifier classifies restype=account&comp=properties as GetAccountInfo / ClassControlRead.
	clsReq := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8089/e2e/testcontainer?restype=account&comp=properties", nil)
	evalReq, ok := h.OperationClassifier(clsReq, protocol.Classification{})
	if !ok || evalReq.Operation != "GetAccountInfo" || evalReq.Class != cpguard.ClassControlRead {
		t.Fatalf("OperationClassifier = (%+v, %v), want GetAccountInfo ClassControlRead", evalReq, ok)
	}

	// 3. Unsupported comp on restype=account returns 400 InvalidQueryParameterValue.
	badComp := doAzReq(h, http.MethodGet, "/e2e?restype=account&comp=unknown", nil, nil)
	if badComp.Code != http.StatusBadRequest {
		t.Fatalf("GET restype=account&comp=unknown = %d, want 400", badComp.Code)
	}

	// 4. Container-scoped UDK SAS (rclone style) with sp=r or sp=l succeeds on GET /e2e/testcontainer?restype=account&comp=properties,
	// while write-only sp=w is rejected with 403 AuthorizationPermissionMismatch.
	udk := auth.UserDelegationKey{
		SignedOid:     "oid-acct",
		SignedTid:     "tid-acct",
		SignedStart:   now.Add(-5 * time.Minute).Format("2006-01-02T15:04:05Z"),
		SignedExpiry:  now.Add(1 * time.Hour).Format("2006-01-02T15:04:05Z"),
		SignedService: "b",
		SignedVersion: "2024-11-04",
	}
	keyBytes, err := deriver.DeriveUDK(context.Background(), udk)
	if err != nil {
		t.Fatal(err)
	}
	udk.Value = base64.StdEncoding.EncodeToString(keyBytes)

	for _, tc := range []struct {
		sp       string
		wantCode int
	}{
		{sp: "r", wantCode: http.StatusOK},
		{sp: "l", wantCode: http.StatusOK},
		{sp: "w", wantCode: http.StatusForbidden},
	} {
		params := map[string]string{
			"sv": "2024-11-04",
			"sr": "c",
			"sp": tc.sp,
			"st": now.Add(-1 * time.Minute).Format("2006-01-02T15:04:05Z"),
			"se": now.Add(1 * time.Hour).Format("2006-01-02T15:04:05Z"),
		}
		sig, err := auth.SignUserDelegationSAS(udk, "e2e", "testcontainer", "", params)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodGet, "https://azure-blob-storage-xyz-uc.a.run.app/e2e/testcontainer?restype=account&comp=properties", nil)
		q := req.URL.Query()
		q.Set("sv", params["sv"])
		q.Set("sr", params["sr"])
		q.Set("sp", params["sp"])
		q.Set("st", params["st"])
		q.Set("se", params["se"])
		q.Set("skoid", udk.SignedOid)
		q.Set("sktid", udk.SignedTid)
		q.Set("skt", udk.SignedStart)
		q.Set("ske", udk.SignedExpiry)
		q.Set("sks", udk.SignedService)
		q.Set("skv", udk.SignedVersion)
		q.Set("sig", sig)
		req.URL.RawQuery = q.Encode()
		req.Header.Set("x-ms-version", "2024-11-04")

		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		if rr.Code != tc.wantCode {
			t.Fatalf("UDK SAS sp=%q GET restype=account&comp=properties = %d, want %d (body=%s)", tc.sp, rr.Code, tc.wantCode, rr.Body.String())
		}
	}
}

func TestAzBlobEmptyAccountNamePathStyleAndBlobVirtualHost(t *testing.T) {
	t.Setenv("AZURE_STORAGE_ACCOUNT", "")
	if got := defaultAzureAccountFromEnv(); got != "" {
		t.Fatalf("defaultAzureAccountFromEnv() when unset = %q, want empty", got)
	}

	store := gcsstore.NewMemoryBackend()
	if _, err := store.CreateBucket(context.Background(), "testcontainer", false); err != nil {
		t.Fatal(err)
	}
	h := NewHandler(HandlerOptions{Store: store})
	if h.accountName != "" {
		t.Fatalf("NewHandler with empty AccountName set accountName=%q, want empty", h.accountName)
	}

	for _, tc := range []struct {
		name      string
		host      string
		target    string
		wantAudit string
	}{
		{
			name:      "customer_custom_host_path_style",
			host:      "customer.example.com:8443",
			target:    "/custacct/testcontainer/nested/path-blob.txt",
			wantAudit: "testcontainer/nested/path-blob.txt",
		},
		{
			name:      "cloud_run_host_path_style",
			host:      "azure-blob-storage-xyz-uc.a.run.app",
			target:    "/anotheracct/testcontainer/run-blob.txt",
			wantAudit: "testcontainer/run-blob.txt",
		},
		{
			name:      "azure_blob_virtual_host",
			host:      "custacct.blob.core.windows.net",
			target:    "/testcontainer/vh/blob.txt",
			wantAudit: "testcontainer/vh/blob.txt",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := []byte("payload-" + tc.name)
			putReq := httptest.NewRequest(http.MethodPut, tc.target, bytes.NewReader(payload))
			putReq.Host = tc.host
			putReq.Header.Set("x-ms-version", "2026-10-06")
			putReq.Header.Set("x-ms-blob-type", "BlockBlob")
			putRR := httptest.NewRecorder()
			h.ServeHTTP(putRR, putReq)
			if putRR.Code != http.StatusCreated {
				t.Fatalf("PUT %s (host=%s) = %d body=%s", tc.target, tc.host, putRR.Code, putRR.Body.String())
			}

			getReq := httptest.NewRequest(http.MethodGet, tc.target, nil)
			getReq.Host = tc.host
			getReq.Header.Set("x-ms-version", "2026-10-06")
			getRR := httptest.NewRecorder()
			h.ServeHTTP(getRR, getReq)
			if getRR.Code != http.StatusOK || !bytes.Equal(getRR.Body.Bytes(), payload) {
				t.Fatalf("GET %s (host=%s) = %d body=%q, want %q", tc.target, tc.host, getRR.Code, getRR.Body.String(), string(payload))
			}

			auditInfo := ExtractAuditTarget(getReq, protocol.Classification{})
			if auditInfo.Resource != tc.wantAudit {
				t.Fatalf("ExtractAuditTarget(%s, host=%s).Resource = %q, want %q", tc.target, tc.host, auditInfo.Resource, tc.wantAudit)
			}
		})
	}

	t.Setenv("AZURE_STORAGE_ACCOUNT", "explicitacct")
	if got := defaultAzureAccountFromEnv(); got != "explicitacct" {
		t.Fatalf("defaultAzureAccountFromEnv() when set = %q, want explicitacct", got)
	}
}

func TestAzBlobSASDefaultDenyPermissionMatrix(t *testing.T) {
	ctx := context.Background()
	store := gcsstore.NewMemoryBackend()
	if _, err := store.CreateBucket(ctx, "c1", false); err != nil {
		t.Fatal(err)
	}
	if _, err := store.PutObject(ctx, gcsstore.PutObjectInput{
		Bucket: "c1",
		Name:   "existing.txt",
		Body:   bytes.NewReader([]byte("hello")),
	}); err != nil {
		t.Fatal(err)
	}
	h := NewHandler(HandlerOptions{Store: store, AccountName: "acct"})

	cases := []struct {
		name    string
		perms   string
		method  string
		restype string
		comp    string
		blob    string
		want    bool
	}{
		{"empty_sp_denied", "", http.MethodGet, "", "", "existing.txt", false},
		{"unknown_method_denied", "racwdlt", http.MethodPatch, "", "", "existing.txt", false},
		{"acl_always_denied", "racwdlt", http.MethodPut, "container", "acl", "", false},
		{"append_cannot_overwrite_blob", "a", http.MethodPut, "", "", "existing.txt", false},
		{"append_can_appendblock", "a", http.MethodPut, "", "appendblock", "existing.txt", true},
		{"append_cannot_set_metadata", "a", http.MethodPut, "", "metadata", "existing.txt", false},
		{"create_cannot_overwrite_existing_blob", "c", http.MethodPut, "", "", "existing.txt", false},
		{"create_can_create_new_blob", "c", http.MethodPut, "", "", "new.txt", true},
		{"create_cannot_set_metadata", "c", http.MethodPut, "", "metadata", "existing.txt", false},
		{"write_can_overwrite_existing_blob", "w", http.MethodPut, "", "", "existing.txt", true},
		{"write_can_set_metadata", "w", http.MethodPut, "", "metadata", "existing.txt", true},
		{"create_cannot_set_tags", "c", http.MethodPut, "", "tags", "existing.txt", false},
		{"tag_can_set_tags", "t", http.MethodPut, "", "tags", "existing.txt", true},
		{"read_can_get_blob", "r", http.MethodGet, "", "", "existing.txt", true},
		{"read_cannot_delete_blob", "r", http.MethodDelete, "", "", "existing.txt", false},
		{"delete_can_delete_blob", "d", http.MethodDelete, "", "", "existing.txt", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := h.sasAllowsOp(ctx, tc.perms, tc.method, tc.restype, tc.comp, "c1", tc.blob)
			if got != tc.want {
				t.Fatalf("sasAllowsOp(perms=%q, method=%s, restype=%q, comp=%q, blob=%q) = %v, want %v",
					tc.perms, tc.method, tc.restype, tc.comp, tc.blob, got, tc.want)
			}
		})
	}

	// End-to-end handler check: AuthMethodAzureSAS with empty SASPermissions is denied with 403.
	req := httptest.NewRequest(http.MethodGet, "http://acct.blob.core.windows.net/c1/existing.txt", nil)
	req = req.WithContext(auth.ContextWithPrincipal(req.Context(), &auth.CallerPrincipal{
		AuthMethod:     auth.AuthMethodAzureSAS,
		SASPermissions: "",
	}))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusForbidden {
		t.Fatalf("empty SASPermissions GET = %d body=%s, want 403", rr.Code, rr.Body.String())
	}
}

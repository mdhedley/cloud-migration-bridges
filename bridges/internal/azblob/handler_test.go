package azblob

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mdhedley/gcp-migration-bridges/bridges/internal/gcsstore"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/gcp-migration-bridges/bridges/pkg/bridgecore/protocol"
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
		"aud":   "gcp-migration-bridges",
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
		TestHMACSecret:   []byte("e2e-test-hmac-secret"),
		TestHMACKeyID:    "e2e-test-key",
		AllowedAudiences: []string{"gcp-migration-bridges"},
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
	validTok := makeAzTestHS256JWT(t, "e2e-test-key", "e2e-test-hmac-secret", "l3-actor@corp.com")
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

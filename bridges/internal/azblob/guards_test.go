package azblob

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/gcsstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/cpguard"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/semantics"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

func newTestAzPipeline(t *testing.T, pageBlobMode bool, semCfg semantics.Config, suppressHdrs bool) (*bridgecore.Pipeline, *Handler, *telemetry.Metrics) {
	t.Helper()
	store := gcsstore.NewMemoryBackend()
	if _, err := store.CreateBucket(context.Background(), "testcontainer", false); err != nil {
		t.Fatal(err)
	}
	deriver, err := auth.NewHMACUDKDeriver(nil)
	if err != nil {
		t.Fatal(err)
	}

	tel, err := telemetry.Init(context.Background(), telemetry.Config{
		ServiceName: "azure-blob-storage-test",
		BridgeName:  "azure-blob-storage",
	})
	if err != nil {
		t.Fatalf("telemetry.Init: %v", err)
	}
	t.Cleanup(func() { _ = tel.Shutdown(context.Background()) })

	semEval, err := semantics.NewEvaluator(semCfg, "azure-blob-storage", tel.Metrics, tel.Logger)
	if err != nil {
		t.Fatalf("semantics.NewEvaluator: %v", err)
	}

	emitter, err := audit.NewEmitter(audit.Config{
		Sink: audit.NewJSONWriterSink(io.Discard),
	})
	if err != nil {
		t.Fatalf("audit.NewEmitter: %v", err)
	}

	h := NewHandler(HandlerOptions{
		Store:        store,
		AccountName:  "e2e",
		UDKDeriver:   deriver,
		Metrics:      tel.Metrics,
		Semantics:    semEval,
		PageBlobMode: pageBlobMode,
	})

	cfg := bridgecore.Config{
		BridgeName:                "azure-blob-storage",
		ServiceVersion:            "test",
		ListenAddr:                "127.0.0.1:0",
		AuthMode:                  auth.AuthModeWorkloadPassthrough,
		GCPProjectID:              "test-project",
		Semantics:                 semCfg,
		SuppressDiagnosticHeaders: suppressHdrs,
		CPGuard: cpguard.Config{
			AutoProvisionDev:    true,
			AllowDestructiveDev: true,
			BridgeName:          "azure-blob-storage",
			TerraformModule:     "//terraform/modules/azure-blob-storage",
		},
	}

	p, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
		Config:               cfg,
		Telemetry:            tel,
		AuditEmitter:         emitter,
		OperationClassifier:  h.OperationClassifier,
		AuditTargetExtractor: ExtractAuditTarget,
		GCPBackendName:       "gcs",
		DefaultProtocol:      protocol.ProtocolAzureREST,
		DefaultAzureSurface:  "blob",
		Handler:              h,
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	return p, h, tel.Metrics
}

func scrapeAzCounter(t *testing.T, m *telemetry.Metrics, name string, labels ...string) float64 {
	t.Helper()
	mfs, err := m.Registry().Gather()
	if err != nil {
		t.Fatalf("Gather: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, metric := range mf.GetMetric() {
			matched := true
			for i := 0; i+1 < len(labels); i += 2 {
				k, v := labels[i], labels[i+1]
				found := false
				for _, lp := range metric.GetLabel() {
					if lp.GetName() == k && lp.GetValue() == v {
						found = true
						break
					}
				}
				if !found {
					matched = false
					break
				}
			}
			if matched {
				return metric.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func TestAzBlobPageBlobStrictAndNonRelaxable(t *testing.T) {
	if PageBlobModeFromEnv() {
		t.Fatal("expected PageBlobModeFromEnv() to default false")
	}
	t.Setenv("ENABLE_PAGEBLOB_PROFILE", "true")
	if !PageBlobModeFromEnv() {
		t.Fatal("expected PageBlobModeFromEnv()=true when ENABLE_PAGEBLOB_PROFILE=true")
	}

	// 1. PageBlobMode=false (default) strictly rejects PutBlob PageBlob and PutPage even under relaxed_all.
	relaxedCfg := semantics.Config{
		Mode:         semantics.ModeRelaxedAll,
		AllowRelaxed: []string{semantics.GuardAzBlobPageBlobUnsupported},
	}
	pOff, _, mOff := newTestAzPipeline(t, false, relaxedCfg, false)

	rrPutBlob := doAzReq(pOff, http.MethodPut, "/e2e/testcontainer/disk.vhd", map[string]string{
		"x-ms-blob-type":           "PageBlob",
		"x-ms-blob-content-length": "2048",
	}, nil)
	if rrPutBlob.Code != http.StatusBadRequest || rrPutBlob.Header().Get("x-ms-error-code") != "InvalidBlobType" {
		t.Fatalf("PageBlob PutBlob disabled = (%d, code=%q, body=%s)", rrPutBlob.Code, rrPutBlob.Header().Get("x-ms-error-code"), rrPutBlob.Body.String())
	}
	if got := rrPutBlob.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginBridgeSemanticStrict) {
		t.Fatalf("PutBlob disabled origin = %q, want %q", got, errmap.OriginBridgeSemanticStrict)
	}

	rrPutPage := doAzReq(pOff, http.MethodPut, "/e2e/testcontainer/disk.vhd?comp=page", map[string]string{
		"x-ms-page-write": "update",
		"x-ms-range":      "bytes=0-511",
	}, make([]byte, 512))
	if rrPutPage.Code != http.StatusBadRequest || rrPutPage.Header().Get("x-ms-error-code") != "InvalidBlobType" {
		t.Fatalf("PageBlob PutPage disabled = (%d, code=%q, body=%s)", rrPutPage.Code, rrPutPage.Header().Get("x-ms-error-code"), rrPutPage.Body.String())
	}
	if got := rrPutPage.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginBridgeSemanticStrict) {
		t.Fatalf("PutPage disabled origin = %q, want %q", got, errmap.OriginBridgeSemanticStrict)
	}

	if got := scrapeAzCounter(t, mOff, telemetry.MetricSemanticRejectionsTotal,
		"source_op", "PutBlob", "semantic_guard", semantics.GuardAzBlobPageBlobUnsupported, "mode", semantics.MetricModeStrictRejected); got != 1 {
		t.Fatalf("PutBlob strict_rejected metric = %v, want 1", got)
	}
	if got := scrapeAzCounter(t, mOff, telemetry.MetricSemanticRejectionsTotal,
		"source_op", "PutPage", "semantic_guard", semantics.GuardAzBlobPageBlobUnsupported, "mode", semantics.MetricModeStrictRejected); got != 1 {
		t.Fatalf("PutPage strict_rejected metric = %v, want 1", got)
	}

	// 2. PageBlobMode=true allows valid aligned PageBlob operations and rejects unaligned PutPage via semantic guard.
	pOn, _, mOn := newTestAzPipeline(t, true, relaxedCfg, false)
	rrCreate := doAzReq(pOn, http.MethodPut, "/e2e/testcontainer/disk.vhd", map[string]string{
		"x-ms-blob-type":           "PageBlob",
		"x-ms-blob-content-length": "2048",
	}, nil)
	if rrCreate.Code != http.StatusCreated {
		t.Fatalf("PageBlob create with PageBlobMode=true = %d body=%s", rrCreate.Code, rrCreate.Body.String())
	}

	rrUnaligned := doAzReq(pOn, http.MethodPut, "/e2e/testcontainer/disk.vhd?comp=page", map[string]string{
		"x-ms-page-write": "update",
		"x-ms-range":      "bytes=0-100",
	}, make([]byte, 101))
	if rrUnaligned.Code != http.StatusBadRequest || rrUnaligned.Header().Get("x-ms-error-code") != "InvalidPageRange" {
		t.Fatalf("unaligned PutPage = (%d, code=%q, body=%s)", rrUnaligned.Code, rrUnaligned.Header().Get("x-ms-error-code"), rrUnaligned.Body.String())
	}
	if got := rrUnaligned.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginBridgeSemanticStrict) {
		t.Fatalf("unaligned PutPage origin = %q, want %q", got, errmap.OriginBridgeSemanticStrict)
	}
	if got := scrapeAzCounter(t, mOn, telemetry.MetricSemanticRejectionsTotal,
		"source_op", "PutPage", "semantic_guard", semantics.GuardAzBlobPageBlobUnsupported, "mode", semantics.MetricModeStrictRejected); got != 1 {
		t.Fatalf("unaligned PutPage strict_rejected metric = %v, want 1", got)
	}
}

func TestAzBlobDirectErrorOriginsAndSuppression(t *testing.T) {
	p, h, m := newTestAzPipeline(t, false, semantics.DefaultConfig(), false)

	// Missing blob -> gcp-backend
	rrMiss := doAzReq(p, http.MethodGet, "/e2e/testcontainer/missing.txt", nil, nil)
	if rrMiss.Code != http.StatusNotFound || rrMiss.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginGCPBackend) {
		t.Fatalf("missing blob = (%d, origin=%q)", rrMiss.Code, rrMiss.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}

	// Forged Bearer -> bridge-auth
	rrAuth := doAzReq(p, http.MethodGet, "/e2e/testcontainer/missing.txt", map[string]string{
		"Authorization": "Bearer forged.jwt.token",
	}, nil)
	if rrAuth.Code != http.StatusUnauthorized || rrAuth.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeAuth) {
		t.Fatalf("forged bearer = (%d, origin=%q)", rrAuth.Code, rrAuth.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}

	// Direct helper origins
	cases := []struct {
		name       string
		invoke     func(w http.ResponseWriter, r *http.Request)
		wantStatus int
		wantOrigin errmap.ErrorOrigin
	}{
		{
			name: "writeXMLErr validation",
			invoke: func(w http.ResponseWriter, r *http.Request) {
				h.writeXMLErr(w, r, http.StatusBadRequest, "InvalidHeaderValue", "bad")
			},
			wantStatus: http.StatusBadRequest,
			wantOrigin: errmap.OriginBridgeValidation,
		},
		{
			name:       "writeStoreErr quota",
			invoke:     func(w http.ResponseWriter, r *http.Request) { h.writeStoreErr(w, r, "c", gcsstore.ErrTooManyRequests) },
			wantStatus: http.StatusServiceUnavailable,
			wantOrigin: errmap.OriginGCPQuota,
		},
		{
			name:       "writeStoreErr internal",
			invoke:     func(w http.ResponseWriter, r *http.Request) { h.writeStoreErr(w, r, "c", errors.New("boom")) },
			wantStatus: http.StatusInternalServerError,
			wantOrigin: errmap.OriginBridgeInternal,
		},
		{
			name:       "writeLeaseErr validation",
			invoke:     func(w http.ResponseWriter, r *http.Request) { h.writeLeaseErr(w, r, false, errLeaseRequired) },
			wantStatus: http.StatusPreconditionFailed,
			wantOrigin: errmap.OriginBridgeValidation,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rr := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPut, "/e2e/testcontainer/b", bytes.NewReader(nil))
			tc.invoke(rr, req)
			if rr.Code != tc.wantStatus || rr.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(tc.wantOrigin) {
				t.Fatalf("got (%d, origin=%q), want (%d, %q)", rr.Code, rr.Header().Get(errmap.HeaderBridgeErrorOrigin), tc.wantStatus, tc.wantOrigin)
			}
		})
	}

	// SuppressDiagnosticHeaders strips wire header while preserving gcp_bridge_error_origins_total metric.
	pSup, _, mSup := newTestAzPipeline(t, false, semantics.DefaultConfig(), true)
	rrSup := doAzReq(pSup, http.MethodPut, "/e2e/testcontainer/disk.vhd", map[string]string{
		"x-ms-blob-type":           "PageBlob",
		"x-ms-blob-content-length": "2048",
	}, nil)
	if rrSup.Code != http.StatusBadRequest {
		t.Fatalf("suppressed PageBlob status = %d", rrSup.Code)
	}
	if got := rrSup.Header().Get(errmap.HeaderBridgeErrorOrigin); got != "" {
		t.Fatalf("expected %s stripped when SuppressDiagnosticHeaders=true, got %q", errmap.HeaderBridgeErrorOrigin, got)
	}
	if got := scrapeAzCounter(t, mSup, telemetry.MetricErrorOriginsTotal,
		"origin", string(errmap.OriginBridgeSemanticStrict), "status_code", "400"); got != 1 {
		t.Fatalf("suppressed error_origins_total metric = %v, want 1", got)
	}
	_ = m
}

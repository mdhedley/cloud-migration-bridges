package s3adv

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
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

func newTestS3Pipeline(t *testing.T, ubla bool, semCfg semantics.Config, suppressHdrs bool) (*bridgecore.Pipeline, *Handler, *telemetry.Metrics) {
	t.Helper()
	store := gcsstore.NewMemoryBackend()
	if _, err := store.CreateBucket(context.Background(), "test-bucket", true); err != nil {
		t.Fatal(err)
	}

	tel, err := telemetry.Init(context.Background(), telemetry.Config{
		ServiceName: "aws-s3-advanced-test",
		BridgeName:  "aws-s3-advanced",
	})
	if err != nil {
		t.Fatalf("telemetry.Init: %v", err)
	}
	t.Cleanup(func() { _ = tel.Shutdown(context.Background()) })

	semEval, err := semantics.NewEvaluator(semCfg, "aws-s3-advanced", tel.Metrics, tel.Logger)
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
		Store:       store,
		Metrics:     tel.Metrics,
		Semantics:   semEval,
		UBLAEnabled: ubla,
	})

	cfg := bridgecore.Config{
		BridgeName:                "aws-s3-advanced",
		ServiceVersion:            "test",
		ListenAddr:                "127.0.0.1:0",
		AuthMode:                  auth.AuthModeWorkloadPassthrough,
		GCPProjectID:              "test-project",
		Semantics:                 semCfg,
		SuppressDiagnosticHeaders: suppressHdrs,
		CPGuard: cpguard.Config{
			AutoProvisionDev:    true,
			AllowDestructiveDev: true,
			BridgeName:          "aws-s3-advanced",
			TerraformModule:     "//terraform/modules/aws-s3-advanced",
		},
	}

	p, err := bridgecore.NewPipeline(context.Background(), bridgecore.PipelineOptions{
		Config:               cfg,
		Telemetry:            tel,
		AuditEmitter:         emitter,
		OperationClassifier:  h.OperationClassifier,
		AuditTargetExtractor: ExtractAuditTarget,
		GCPBackendName:       "gcs",
		DefaultProtocol:      protocol.ProtocolAWSS3RESTXML,
		DefaultService:       "s3",
		Handler:              h,
	})
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	return p, h, tel.Metrics
}

func scrapeS3Counter(t *testing.T, m *telemetry.Metrics, name string, labels ...string) float64 {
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

func TestS3NonUniformACLGrantStrictRelaxedAndDisabled(t *testing.T) {
	// 1. Strict mode with UBLAEnabled=true.
	pStrict, _, mStrict := newTestS3Pipeline(t, true, semantics.DefaultConfig(), false)

	// Allowed canned ACLs: "", "private", "bucket-owner-full-control".
	for _, acl := range []string{"", "private", "bucket-owner-full-control"} {
		hdrs := map[string]string{}
		if acl != "" {
			hdrs["x-amz-acl"] = acl
		}
		rr := doS3Req(pStrict, http.MethodPut, "/test-bucket/obj.txt", hdrs, []byte("ok"))
		if rr.Code != http.StatusOK {
			t.Fatalf("PutObject x-amz-acl=%q status = %d body=%s", acl, rr.Code, rr.Body.String())
		}
	}

	// Rejected ACL ops in strict mode.
	rejectedCases := []struct {
		name   string
		op     string
		method string
		target string
		hdrs   map[string]string
		body   []byte
	}{
		{"PutBucketAcl", "PutBucketAcl", http.MethodPut, "/test-bucket?acl", nil, nil},
		{"PutObjectAcl", "PutObjectAcl", http.MethodPut, "/test-bucket/obj.txt?acl", nil, nil},
		{"PutObject public-read", "PutObject", http.MethodPut, "/test-bucket/pub.txt", map[string]string{"x-amz-acl": "public-read"}, []byte("hi")},
		{"CopyObject authenticated-read", "CopyObject", http.MethodPut, "/test-bucket/copy.txt", map[string]string{"x-amz-copy-source": "/test-bucket/obj.txt", "x-amz-acl": "authenticated-read"}, nil},
		{"CreateMultipartUpload public-read-write", "CreateMultipartUpload", http.MethodPost, "/test-bucket/mpu.bin?uploads", map[string]string{"x-amz-acl": "public-read-write"}, nil},
	}

	for _, tc := range rejectedCases {
		t.Run(tc.name, func(t *testing.T) {
			rr := doS3Req(pStrict, tc.method, tc.target, tc.hdrs, tc.body)
			if rr.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400 body=%s", rr.Code, rr.Body.String())
			}
			if !strings.Contains(rr.Body.String(), "<Code>AccessControlListNotSupported</Code>") {
				t.Fatalf("missing AccessControlListNotSupported in body: %s", rr.Body.String())
			}
			if got := rr.Header().Get(errmap.HeaderBridgeErrorOrigin); got != string(errmap.OriginBridgeSemanticStrict) {
				t.Fatalf("%s = %q, want %q", errmap.HeaderBridgeErrorOrigin, got, errmap.OriginBridgeSemanticStrict)
			}
			if got := scrapeS3Counter(t, mStrict, telemetry.MetricSemanticRejectionsTotal,
				"source_op", tc.op, "semantic_guard", semantics.GuardS3NonUniformACLGrant, "mode", semantics.MetricModeStrictRejected); got != 1 {
				t.Fatalf("%s strict_rejected metric = %v, want 1", tc.op, got)
			}
		})
	}

	// 2. Relaxed allowlist allows ACL operations and increments relaxed_allowed + unmapped warning.
	pRelax, _, mRelax := newTestS3Pipeline(t, true, semantics.Config{
		Mode:         semantics.ModeStrict,
		AllowRelaxed: []string{semantics.GuardS3NonUniformACLGrant},
	}, false)

	if rr := doS3Req(pRelax, http.MethodPut, "/test-bucket/obj.txt", map[string]string{"x-amz-acl": "public-read"}, []byte("hi")); rr.Code != http.StatusOK {
		t.Fatalf("relaxed PutObject = %d body=%s", rr.Code, rr.Body.String())
	}
	if rr := doS3Req(pRelax, http.MethodPut, "/test-bucket?acl", nil, nil); rr.Code != http.StatusOK {
		t.Fatalf("relaxed PutBucketAcl = %d body=%s", rr.Code, rr.Body.String())
	}
	if rr := doS3Req(pRelax, http.MethodPut, "/test-bucket/obj.txt?acl", nil, nil); rr.Code != http.StatusOK {
		t.Fatalf("relaxed PutObjectAcl = %d body=%s", rr.Code, rr.Body.String())
	}
	if got := scrapeS3Counter(t, mRelax, telemetry.MetricUnmappedFeatureWarningsTotal,
		"feature", semantics.GuardS3NonUniformACLGrant); got != 3 {
		t.Fatalf("relaxed unmapped warning metric = %v, want 3", got)
	}

	// 3. UBLAEnabledFromEnv defaults true and respects S3_UBLA_ENABLED=false.
	if !UBLAEnabledFromEnv() {
		t.Fatal("expected UBLAEnabledFromEnv() to default true")
	}
	t.Setenv("S3_UBLA_ENABLED", "false")
	if UBLAEnabledFromEnv() {
		t.Fatal("expected UBLAEnabledFromEnv()=false when S3_UBLA_ENABLED=false")
	}
	pDisabled, _, _ := newTestS3Pipeline(t, false, semantics.DefaultConfig(), false)
	if rr := doS3Req(pDisabled, http.MethodPut, "/test-bucket/obj2.txt", map[string]string{"x-amz-acl": "public-read"}, []byte("hi")); rr.Code != http.StatusOK {
		t.Fatalf("UBLA disabled PutObject = %d body=%s", rr.Code, rr.Body.String())
	}
}

func TestS3DirectErrorOriginsAndSuppression(t *testing.T) {
	p, h, m := newTestS3Pipeline(t, true, semantics.DefaultConfig(), false)

	// Missing bucket -> gcp-backend
	rrMiss := doS3Req(p, http.MethodHead, "/no-such-bucket", nil, nil)
	if rrMiss.Code != http.StatusNotFound || rrMiss.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginGCPBackend) {
		t.Fatalf("missing bucket = (%d, origin=%q)", rrMiss.Code, rrMiss.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}

	// Malformed XML -> bridge-validation
	rrXML := doS3Req(p, http.MethodPut, "/test-bucket?tagging", nil, []byte("<bad"))
	if rrXML.Code != http.StatusBadRequest || rrXML.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(errmap.OriginBridgeValidation) {
		t.Fatalf("bad XML = (%d, origin=%q)", rrXML.Code, rrXML.Header().Get(errmap.HeaderBridgeErrorOrigin))
	}

	// Direct helper origins
	cases := []struct {
		name       string
		invoke     func(w http.ResponseWriter, r *http.Request)
		wantStatus int
		wantOrigin errmap.ErrorOrigin
	}{
		{
			name: "writeBodyDecodeErr auth",
			invoke: func(w http.ResponseWriter, r *http.Request) {
				h.writeBodyDecodeErr(w, r, "b", "k", auth.ErrSignatureDoesNotMatch)
			},
			wantStatus: http.StatusForbidden,
			wantOrigin: errmap.OriginBridgeAuth,
		},
		{
			name:       "writePutErr validation",
			invoke:     func(w http.ResponseWriter, r *http.Request) { h.writePutErr(w, r, "b", "k", gcsstore.ErrBadDigest) },
			wantStatus: http.StatusBadRequest,
			wantOrigin: errmap.OriginBridgeValidation,
		},
		{
			name: "writeStoreErr iam",
			invoke: func(w http.ResponseWriter, r *http.Request) {
				h.writeStoreErr(w, r, "b", "k", gcsstore.ErrAccessDenied)
			},
			wantStatus: http.StatusForbidden,
			wantOrigin: errmap.OriginGCPIAM,
		},
		{
			name: "writeStoreErr quota",
			invoke: func(w http.ResponseWriter, r *http.Request) {
				h.writeStoreErr(w, r, "b", "k", gcsstore.ErrTooManyRequests)
			},
			wantStatus: http.StatusServiceUnavailable,
			wantOrigin: errmap.OriginGCPQuota,
		},
		{
			name:       "writeStoreErr internal",
			invoke:     func(w http.ResponseWriter, r *http.Request) { h.writeStoreErr(w, r, "b", "k", errors.New("boom")) },
			wantStatus: http.StatusInternalServerError,
			wantOrigin: errmap.OriginBridgeInternal,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rr := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPut, "/b/k", bytes.NewReader(nil))
			tc.invoke(rr, req)
			if rr.Code != tc.wantStatus || rr.Header().Get(errmap.HeaderBridgeErrorOrigin) != string(tc.wantOrigin) {
				t.Fatalf("got (%d, origin=%q), want (%d, %q)", rr.Code, rr.Header().Get(errmap.HeaderBridgeErrorOrigin), tc.wantStatus, tc.wantOrigin)
			}
		})
	}

	// SuppressDiagnosticHeaders strips wire header while preserving gcp_bridge_error_origins_total metric.
	pSup, _, mSup := newTestS3Pipeline(t, true, semantics.DefaultConfig(), true)
	rrSup := doS3Req(pSup, http.MethodPut, "/test-bucket?acl", nil, nil)
	if rrSup.Code != http.StatusBadRequest {
		t.Fatalf("suppressed PutBucketAcl status = %d", rrSup.Code)
	}
	if got := rrSup.Header().Get(errmap.HeaderBridgeErrorOrigin); got != "" {
		t.Fatalf("expected %s stripped when SuppressDiagnosticHeaders=true, got %q", errmap.HeaderBridgeErrorOrigin, got)
	}
	if got := scrapeS3Counter(t, mSup, telemetry.MetricErrorOriginsTotal,
		"origin", string(errmap.OriginBridgeSemanticStrict), "status_code", "400"); got != 1 {
		t.Fatalf("suppressed error_origins_total metric = %v, want 1", got)
	}
	_ = m
}

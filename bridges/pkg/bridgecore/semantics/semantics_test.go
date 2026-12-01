package semantics

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/telemetry"
)

func TestConfigFromLookupAndValidation(t *testing.T) {
	// Defaults
	cfg, err := ConfigFromLookup(nil)
	if err != nil {
		t.Fatalf("ConfigFromLookup(nil): %v", err)
	}
	if cfg.Mode != ModeStrict || cfg.MaxLeaseDuration != 12*time.Hour || cfg.CPUIdle {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}

	// Custom values + CLOUD_RUN_CPU_IDLE fallback
	env := map[string]string{
		EnvSemanticMode:          "RELAXED_ALL",
		EnvAllowRelaxedSemantics: " ddb.gsi_consistent_read , s3.non_uniform_acl_grant ",
		EnvMaxLeaseDuration:      "6h",
		EnvCloudRunCPUIdle:       "true",
	}
	cfg, err = ConfigFromLookup(func(k string) (string, bool) { v, ok := env[k]; return v, ok })
	if err != nil {
		t.Fatalf("ConfigFromLookup(custom): %v", err)
	}
	if cfg.Mode != ModeRelaxedAll || len(cfg.AllowRelaxed) != 2 || cfg.MaxLeaseDuration != 6*time.Hour || !cfg.CPUIdle {
		t.Fatalf("unexpected custom config: %+v", cfg)
	}

	// BRIDGE_CPU_IDLE takes precedence over CLOUD_RUN_CPU_IDLE
	env[EnvBridgeCPUIdle] = "false"
	cfg, err = ConfigFromLookup(func(k string) (string, bool) { v, ok := env[k]; return v, ok })
	if err != nil || cfg.CPUIdle {
		t.Fatalf("expected BRIDGE_CPU_IDLE=false precedence, got cfg=%+v err=%v", cfg, err)
	}

	// Fail closed on invalid mode / duration / bool
	badCases := []map[string]string{
		{EnvSemanticMode: "permissive"},
		{EnvMaxLeaseDuration: "not-a-duration"},
		{EnvMaxLeaseDuration: "-5s"},
		{EnvBridgeCPUIdle: "maybe"},
		{EnvCloudRunCPUIdle: "nope"},
	}
	for _, bc := range badCases {
		if _, err := ConfigFromLookup(func(k string) (string, bool) { v, ok := bc[k]; return v, ok }); err == nil {
			t.Errorf("expected error for bad config %+v", bc)
		}
	}
}

func TestCanonicalCatalogAndNonRelaxableEnforcement(t *testing.T) {
	catalog := Catalog()
	if len(catalog) != 8 {
		t.Fatalf("Catalog() len = %d, want 8", len(catalog))
	}

	nonRelaxable := []string{
		GuardDDBTransactLimitExceeded,
		GuardCosmosUnsupportedSQLBuiltin,
		GuardAzBlobPageBlobUnsupported,
		GuardNoSQLResidualScanLimitExceeded,
	}
	relaxable := []string{
		GuardDDBGSIConsistentRead,
		GuardCosmosConsistencyLevelMismatch,
		GuardSQSVisibilityExceedsMaxHeartbeat,
		GuardS3NonUniformACLGrant,
	}

	// Even under ModeRelaxedAll + explicit allowlist of every guard, non-relaxable guards NEVER relax.
	allIDs := append(append([]string{}, nonRelaxable...), relaxable...)
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	m := telemetry.NewMetrics()

	ev, err := NewEvaluator(Config{
		Mode:         ModeRelaxedAll,
		AllowRelaxed: allIDs,
	}, "test-bridge", m, logger)
	if err != nil {
		t.Fatalf("NewEvaluator: %v", err)
	}

	for _, id := range nonRelaxable {
		if ev.IsRelaxed(id) {
			t.Errorf("non-relaxable guard %q reported IsRelaxed=true under relaxed_all", id)
		}
		err := ev.Check(context.Background(), id, "TestOp", "strict violation", nil)
		if err == nil {
			t.Fatalf("non-relaxable guard %q returned nil under relaxed_all", id)
		}
		var de *errmap.DomainError
		if !errors.As(err, &de) {
			t.Fatalf("guard %q did not return *errmap.DomainError: %T", id, err)
		}
		if de.Origin != errmap.OriginBridgeSemanticStrict {
			t.Errorf("guard %q Origin = %q, want %q", id, de.Origin, errmap.OriginBridgeSemanticStrict)
		}
		if de.ExtraHeaders[HeaderErrorOrigin] != ErrorOriginSemanticStrict {
			t.Errorf("guard %q ExtraHeaders[%s] = %q", id, HeaderErrorOrigin, de.ExtraHeaders[HeaderErrorOrigin])
		}
	}

	for _, id := range relaxable {
		if !ev.IsRelaxed(id) {
			t.Errorf("relaxable guard %q reported IsRelaxed=false under relaxed_all", id)
		}
	}

	if !strings.Contains(logBuf.String(), "refusing to relax non-relaxable semantic guard") {
		t.Errorf("expected warning log when attempting to allowlist non-relaxable guard, got: %s", logBuf.String())
	}
}

func TestStrictRejectMetricsHeadersAndContextTracker(t *testing.T) {
	m := telemetry.NewMetrics()
	ev, err := NewEvaluator(DefaultConfig(), "aws-dynamodb", m, slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil)))
	if err != nil {
		t.Fatalf("NewEvaluator: %v", err)
	}

	ctx, tracker := WithEventTracker(context.Background())
	custom := &errmap.DomainError{
		Kind:       errmap.KindInvalidArgument,
		HTTPStatus: http.StatusBadRequest,
		Code:       "ValidationException",
	}
	err = ev.Check(ctx, GuardDDBGSIConsistentRead, "Query", "consistent read on GSI unsupported", custom)
	if err == nil {
		t.Fatalf("expected strict guard error")
	}
	// Caller's customErr must not be mutated in place.
	if custom.Origin != "" || custom.Message != "" {
		t.Fatalf("caller customErr mutated: %+v", custom)
	}

	var de *errmap.DomainError
	if !errors.As(err, &de) || de.Origin != errmap.OriginBridgeSemanticStrict {
		t.Fatalf("unexpected error: %+v", err)
	}

	snap := tracker.Snapshot()
	if snap.SemanticGuard != GuardDDBGSIConsistentRead || snap.Mode != MetricModeStrictRejected || snap.UnmappedFeature != "" {
		t.Fatalf("unexpected tracker snapshot: %+v", snap)
	}

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	want := `gcp_bridge_semantic_rejections_total{bridge="aws-dynamodb",mode="strict_rejected",semantic_guard="ddb.gsi_consistent_read",source_op="Query"} 1`
	if !strings.Contains(body, want) {
		t.Fatalf("metrics missing %q\ngot:\n%s", want, body)
	}
}

func TestGranularAllowlistRelaxedMetricsAndTracker(t *testing.T) {
	m := telemetry.NewMetrics()
	ev, err := NewEvaluator(Config{
		Mode:         ModeStrict,
		AllowRelaxed: []string{GuardS3NonUniformACLGrant},
	}, "aws-s3-advanced", m, slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil)))
	if err != nil {
		t.Fatalf("NewEvaluator: %v", err)
	}

	// Allowed guard passes and increments both semantic_rejections(relaxed_allowed) and unmapped_feature_warnings.
	ctx, tracker := WithEventTracker(context.Background())
	if err := ev.Check(ctx, GuardS3NonUniformACLGrant, "PutObject", "ACL ignored under UBLA", nil); err != nil {
		t.Fatalf("expected relaxed guard to return nil, got %v", err)
	}
	snap := tracker.Snapshot()
	if snap.SemanticGuard != GuardS3NonUniformACLGrant || snap.Mode != MetricModeRelaxedAllowed || snap.UnmappedFeature != GuardS3NonUniformACLGrant {
		t.Fatalf("unexpected relaxed snapshot: %+v", snap)
	}

	// Non-allowlisted relaxable guard still rejects strictly.
	if err := ev.Check(context.Background(), GuardDDBGSIConsistentRead, "Query", "rejected", nil); err == nil {
		t.Fatalf("non-allowlisted guard must still reject in strict mode")
	}

	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{
		`gcp_bridge_semantic_rejections_total{bridge="aws-s3-advanced",mode="relaxed_allowed",semantic_guard="s3.non_uniform_acl_grant",source_op="PutObject"} 1`,
		`gcp_bridge_unmapped_feature_warnings_total{bridge="aws-s3-advanced",feature="s3.non_uniform_acl_grant"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics missing %q\ngot:\n%s", want, body)
		}
	}
}

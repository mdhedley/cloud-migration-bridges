package scanner_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/report"
	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/scanner"
)

func TestScanWithProfileMergesRuntimeObservations(t *testing.T) {
	dir := t.TempDir()
	_ = os.WriteFile(filepath.Join(dir, "app.py"), []byte(
		"import boto3\nddb = boto3.client(\"dynamodb\")\nddb.put_item(TableName=\"Orders\", Item={\"PK\": {\"S\": \"1\"}})\n",
	), 0o644)

	profilePath := filepath.Join(t.TempDir(), "observe.ndjson")
	profileData := strings.Join([]string{
		`{"schema":"bridge.observe.summary.v1","timestamp":"2026-11-29T00:00:00Z","bridgeId":"aws-dynamodb","sourceOp":"Query","method":"POST","statusClass":"2xx","count":42,"exprSkeletons":["KeyConditionExpression:#attr = :val","FilterExpression:begins_with(#attr, :val)"],"headerKeys":["content-type","x-amz-target"],"payloadBucket":"1B-1KB"}`,
		`{"schema":"bridge.observe.summary.v1","timestamp":"2026-11-29T00:00:10Z","bridgeId":"aws-dynamodb","sourceOp":"Query","method":"POST","statusClass":"4xx","count":3,"exprSkeletons":["KeyConditionExpression:#attr = :val"],"payloadBucket":"1B-1KB","semanticGuard":"ddb.gsi_consistent_read"}`,
		`{"schema":"bridge.observe.summary.v1","timestamp":"2026-11-29T00:00:20Z","bridgeId":"azure-cosmos-nosql","sourceOp":"QueryItems","method":"POST","statusClass":"4xx","count":1,"sqlSkeleton":"SELECT * FROM #root WHERE ST_DISTANCE(#ident, @p) < 0","payloadBucket":"1B-1KB","semanticGuard":"cosmos.unsupported_sql_builtin"}`,
		`{"schema":"bridge.observe.summary.v1","timestamp":"2026-11-29T00:00:30Z","bridgeId":"aws-s3-advanced","sourceOp":"PutObject","method":"PUT","statusClass":"2xx","count":5,"payloadBucket":"1KB-16KB","unmappedFeature":"s3.non_uniform_acl_grant"}`,
	}, "\n") + "\n"
	if err := os.WriteFile(profilePath, []byte(profileData), 0o644); err != nil {
		t.Fatalf("write profile: %v", err)
	}

	ms := loadTestManifests(t)

	staticOnly, err := scanner.Scan(dir, ms)
	if err != nil {
		t.Fatalf("static Scan failed: %v", err)
	}
	if staticOnly.RuntimeProfile != nil || staticOnly.Summary.RuntimeFindings != 0 {
		t.Fatalf("expected static-only scan to have no runtime profile metadata")
	}

	merged, err := scanner.ScanWithProfile(dir, ms, profilePath)
	if err != nil {
		t.Fatalf("ScanWithProfile failed: %v", err)
	}
	if merged.Summary.TotalFindings != staticOnly.Summary.TotalFindings+4 {
		t.Fatalf("expected %d total findings, got %d", staticOnly.Summary.TotalFindings+4, merged.Summary.TotalFindings)
	}
	if merged.Summary.RuntimeFindings != 4 {
		t.Fatalf("expected 4 runtime findings, got %d", merged.Summary.RuntimeFindings)
	}
	if merged.Summary.ReadinessScore >= staticOnly.Summary.ReadinessScore {
		t.Fatalf("expected readiness score to decrease due to runtime guard/blocker: static=%.1f merged=%.1f",
			staticOnly.Summary.ReadinessScore, merged.Summary.ReadinessScore)
	}
	if merged.RuntimeProfile == nil || merged.RuntimeProfile.TotalObservedRequests != 51 {
		t.Fatalf("unexpected RuntimeProfile summary: %+v", merged.RuntimeProfile)
	}

	var sawExpr, sawGuard, sawBlocker, sawUnmapped bool
	for _, f := range merged.Findings {
		if f.Source != scanner.SourceRuntimeProfile {
			continue
		}
		if len(f.ExprSkeletons) == 2 && f.BridgeSlug == "aws-dynamodb" && f.Verdict == scanner.VerdictPassStage1 {
			sawExpr = true
		}
		if f.SemanticGuard == "ddb.gsi_consistent_read" && f.Verdict == scanner.VerdictWarnConfigOrScale {
			sawGuard = true
		}
		if f.SemanticGuard == "cosmos.unsupported_sql_builtin" && f.Verdict == scanner.VerdictBlockerUnsupported {
			sawBlocker = true
		}
		if f.UnmappedFeature == "s3.non_uniform_acl_grant" && f.Verdict == scanner.VerdictWarnConfigOrScale {
			sawUnmapped = true
		}
	}
	if !sawExpr || !sawGuard || !sawBlocker || !sawUnmapped {
		t.Fatalf("missing expected runtime findings: expr=%v guard=%v blocker=%v unmapped=%v findings=%+v",
			sawExpr, sawGuard, sawBlocker, sawUnmapped, merged.Findings)
	}

	mdBytes, err := report.Render(merged, "markdown")
	if err != nil {
		t.Fatalf("render markdown: %v", err)
	}
	md := string(mdBytes)
	for _, want := range []string{
		"Runtime Profile Merge",
		"runtime-profile",
		"ddb.gsi_consistent_read",
		"cosmos.unsupported_sql_builtin",
		"s3.non_uniform_acl_grant",
		"ST_DISTANCE",
	} {
		if !strings.Contains(md, want) {
			t.Fatalf("markdown report missing %q:\n%s", want, md)
		}
	}

	jsonBytes, err := report.Render(merged, "json")
	if err != nil {
		t.Fatalf("render json: %v", err)
	}
	if !strings.Contains(string(jsonBytes), `"source": "runtime-profile"`) {
		t.Fatalf("json report missing runtime-profile source:\n%s", string(jsonBytes))
	}
}

func TestRecommendationsUseCanonicalKebabCaseBackendProfiles(t *testing.T) {
	dir := t.TempDir()
	// Trigger static TransactWriteItems recommendation in rules.go
	if err := os.WriteFile(filepath.Join(dir, "txn.py"), []byte(
		"import boto3\nddb = boto3.client(\"dynamodb\")\nddb.transact_write_items(TransactItems=[])\n",
	), 0o644); err != nil {
		t.Fatalf("write txn.py: %v", err)
	}

	// Trigger all three backend_profile runtime guard recommendations in runtime.go
	profilePath := filepath.Join(t.TempDir(), "guards.ndjson")
	profileData := strings.Join([]string{
		`{"schema":"bridge.observe.summary.v1","timestamp":"2026-11-29T00:00:10Z","bridgeId":"aws-dynamodb","sourceOp":"Query","method":"POST","statusClass":"4xx","count":1,"payloadBucket":"1B-1KB","semanticGuard":"ddb.gsi_consistent_read"}`,
		`{"schema":"bridge.observe.summary.v1","timestamp":"2026-11-29T00:00:20Z","bridgeId":"aws-dynamodb","sourceOp":"TransactWriteItems","method":"POST","statusClass":"4xx","count":1,"payloadBucket":"1B-1KB","semanticGuard":"ddb.transact_limit_exceeded"}`,
		`{"schema":"bridge.observe.summary.v1","timestamp":"2026-11-29T00:00:30Z","bridgeId":"azure-cosmos-nosql","sourceOp":"ReadItem","method":"GET","statusClass":"4xx","count":1,"payloadBucket":"1B-1KB","semanticGuard":"cosmos.consistency_level_mismatch"}`,
	}, "\n") + "\n"
	if err := os.WriteFile(profilePath, []byte(profileData), 0o644); err != nil {
		t.Fatalf("write profile: %v", err)
	}

	ms := loadTestManifests(t)
	res, err := scanner.ScanWithProfile(dir, ms, profilePath)
	if err != nil {
		t.Fatalf("ScanWithProfile failed: %v", err)
	}

	checked := map[string]bool{
		"static:TransactWriteItems":         false,
		"ddb.gsi_consistent_read":           false,
		"ddb.transact_limit_exceeded":       false,
		"cosmos.consistency_level_mismatch": false,
	}

	assertCanonical := func(label, rec string, wants ...string) {
		for _, bad := range []string{`"spanner"`, `"firestore_enterprise"`, `"bigtable"`, "(bigtable "} {
			if strings.Contains(rec, bad) {
				t.Errorf("%s recommendation uses non-canonical profile token %s: %q", label, bad, rec)
			}
		}
		for _, want := range wants {
			if !strings.Contains(rec, want) {
				t.Errorf("%s recommendation missing canonical profile %q: %q", label, want, rec)
			}
		}
	}

	for _, f := range res.Findings {
		switch {
		case f.Source != scanner.SourceRuntimeProfile && f.Operation == "TransactWriteItems":
			checked["static:TransactWriteItems"] = true
			assertCanonical("static:TransactWriteItems", f.Recommendation, `"cloud-spanner"`, `"firestore-native"`, `"cloud-bigtable"`)
		case f.SemanticGuard == "ddb.gsi_consistent_read":
			checked["ddb.gsi_consistent_read"] = true
			assertCanonical(f.SemanticGuard, f.Recommendation, `"cloud-spanner"`)
		case f.SemanticGuard == "ddb.transact_limit_exceeded":
			checked["ddb.transact_limit_exceeded"] = true
			assertCanonical(f.SemanticGuard, f.Recommendation, `"firestore-native"`, `"cloud-spanner"`, "cloud-bigtable")
		case f.SemanticGuard == "cosmos.consistency_level_mismatch":
			checked["cosmos.consistency_level_mismatch"] = true
			assertCanonical(f.SemanticGuard, f.Recommendation, `"cloud-spanner"`)
		}
	}

	for key, seen := range checked {
		if !seen {
			t.Errorf("did not observe expected finding %q in scan output", key)
		}
	}
}

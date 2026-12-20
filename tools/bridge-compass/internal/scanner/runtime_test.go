package scanner_test

import (
	"os"
	"path/filepath"
	"regexp"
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
	if merged.Summary.ReadinessScore == nil || staticOnly.Summary.ReadinessScore == nil || *merged.Summary.ReadinessScore >= *staticOnly.Summary.ReadinessScore {
		t.Fatalf("expected readiness score to decrease due to runtime guard/blocker: static=%s merged=%s",
			staticOnly.Summary.ReadinessScoreString(), merged.Summary.ReadinessScoreString())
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

func TestScanWithProfileRecommendsCanonicalBackendProfiles(t *testing.T) {
	dir := t.TempDir()
	profilePath := filepath.Join(t.TempDir(), "guards.ndjson")
	profileData := strings.Join([]string{
		`{"schema":"bridge.observe.summary.v1","timestamp":"2026-11-29T00:00:00Z","bridgeId":"aws-dynamodb","sourceOp":"Query","method":"POST","statusClass":"4xx","count":2,"payloadBucket":"1B-1KB","semanticGuard":"ddb.gsi_consistent_read"}`,
		`{"schema":"bridge.observe.summary.v1","timestamp":"2026-11-29T00:00:10Z","bridgeId":"aws-dynamodb","sourceOp":"TransactWriteItems","method":"POST","statusClass":"4xx","count":4,"payloadBucket":"1KB-16KB","semanticGuard":"ddb.transact_limit_exceeded"}`,
		`{"schema":"bridge.observe.summary.v1","timestamp":"2026-11-29T00:00:20Z","bridgeId":"azure-cosmos-nosql","sourceOp":"ReadItem","method":"GET","statusClass":"4xx","count":1,"payloadBucket":"1B-1KB","semanticGuard":"cosmos.consistency_level_mismatch"}`,
	}, "\n") + "\n"
	if err := os.WriteFile(profilePath, []byte(profileData), 0o644); err != nil {
		t.Fatalf("write profile: %v", err)
	}

	merged, err := scanner.ScanWithProfile(dir, loadTestManifests(t), profilePath)
	if err != nil {
		t.Fatalf("ScanWithProfile failed: %v", err)
	}

	kebabRe := regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)
	quotedRe := regexp.MustCompile(`"([^"]+)"`)
	allowedNoSQLProfiles := map[string]bool{
		"firestore-native": true,
		"cloud-spanner":    true,
		"cloud-bigtable":   true,
	}

	wantSubstrings := map[string][]string{
		"ddb.gsi_consistent_read":           {`backend_profile = "cloud-spanner"`},
		"ddb.transact_limit_exceeded":       {`backend_profile = "firestore-native"`, `"cloud-spanner"`, `cloud-bigtable`},
		"cosmos.consistency_level_mismatch": {`backend_profile = "cloud-spanner"`},
	}
	seen := make(map[string]bool, len(wantSubstrings))

	for _, f := range merged.Findings {
		wants, ok := wantSubstrings[f.SemanticGuard]
		if !ok {
			continue
		}
		seen[f.SemanticGuard] = true
		if f.Verdict != scanner.VerdictWarnConfigOrScale {
			t.Fatalf("guard %s: expected WARN_CONFIG_OR_SCALE, got %s", f.SemanticGuard, f.Verdict)
		}
		for _, want := range wants {
			if !strings.Contains(f.Recommendation, want) {
				t.Fatalf("guard %s: recommendation missing %q: %q", f.SemanticGuard, want, f.Recommendation)
			}
		}
		for _, bad := range []string{`"spanner"`, `"firestore_enterprise"`, `firestore_enterprise`, `"bigtable"`, `(bigtable `} {
			if strings.Contains(f.Recommendation, bad) {
				t.Fatalf("guard %s: recommendation contains non-canonical backend_profile %s: %q", f.SemanticGuard, bad, f.Recommendation)
			}
		}
		matches := quotedRe.FindAllStringSubmatch(f.Recommendation, -1)
		if len(matches) == 0 {
			t.Fatalf("guard %s: expected quoted backend_profile values in %q", f.SemanticGuard, f.Recommendation)
		}
		for _, m := range matches {
			val := m[1]
			if !kebabRe.MatchString(val) || !allowedNoSQLProfiles[val] {
				t.Fatalf("guard %s: quoted backend_profile %q is not a valid canonical NoSQL profile in %q", f.SemanticGuard, val, f.Recommendation)
			}
		}
	}

	for guard := range wantSubstrings {
		if !seen[guard] {
			t.Fatalf("missing runtime finding for semantic guard %q in %+v", guard, merged.Findings)
		}
	}
}

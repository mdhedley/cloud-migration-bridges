package evolution_test

import (
	"strings"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/evolution"
	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/manifests"
	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/scanner"
)

func TestEvolutionPlanUsesCanonicalScopesAndStage3Retirement(t *testing.T) {
	ms, err := manifests.Load("", ".")
	if err != nil {
		t.Fatalf("load manifests: %v", err)
	}
	res := &scanner.ScanResult{
		TargetPath: "/tmp/app",
		Findings: []scanner.Finding{
			{
				File:       "orders.py",
				Line:       3,
				Language:   "python",
				BridgeID:   "aws-dynamodb",
				BridgeSlug: "aws-dynamodb",
				Symbol:     "ddb.put_item",
				Verdict:    scanner.VerdictPassStage1,
			},
		},
	}

	plan := evolution.Build(res, ms, "2")
	md, err := evolution.Render(plan, "markdown")
	if err != nil {
		t.Fatalf("render markdown: %v", err)
	}
	txt := string(md)
	if !strings.Contains(txt, "orders.py:3") {
		t.Fatalf("missing file:line in evolution plan:\n%s", txt)
	}
	if !strings.Contains(txt, "cloud-migration-bridges") {
		t.Fatalf("missing cloud-migration-bridges wrapper package:\n%s", txt)
	}
	if !strings.Contains(txt, "resources_only") {
		t.Fatalf("missing Stage 3 resources_only:\n%s", txt)
	}
	if strings.Contains(txt, "@gcp-bridges/") {
		t.Fatalf("forbidden @gcp-bridges/ scope emitted:\n%s", txt)
	}
}

func TestEvolutionPlanCategory0GraduationChecklist(t *testing.T) {
	ms := []manifests.Manifest{
		{
			BridgeID:        "aws-dynamodb",
			LifecycleStatus: "maintenance_category0_available",
			Category0Target: &manifests.Category0Target{
				TargetService: "Cloud Firestore Native API",
				MinSDKVersion: "2.19.0",
				GuidePath:     "docs/playbooks/stage1-to-stage3-evolution.md",
			},
		},
	}
	res := &scanner.ScanResult{
		TargetPath: "/tmp/app",
		Findings: []scanner.Finding{
			{
				File:       "orders.py",
				Line:       3,
				Language:   "python",
				BridgeID:   "aws-dynamodb",
				BridgeSlug: "aws-dynamodb",
				Symbol:     "ddb.put_item",
				Verdict:    scanner.VerdictPassNativeGCP,
			},
		},
	}

	plan := evolution.BuildWithOptions(res, ms, evolution.Options{
		TargetStage: "3",
		ToCategory0: true,
	})
	if len(plan.Category0Graduations) != 1 {
		t.Fatalf("expected 1 Category 0 graduation entry, got %+v", plan.Category0Graduations)
	}
	md, err := evolution.Render(plan, "markdown")
	if err != nil {
		t.Fatalf("render markdown: %v", err)
	}
	txt := string(md)
	for _, want := range []string{
		"Stage 1 -> Stage 3",
		"Category 0 Native GCP Graduation Checklist",
		"Cloud Firestore Native API",
		"maintenance_category0_available",
		"resources_only",
		"12 months",
	} {
		if !strings.Contains(txt, want) {
			t.Fatalf("missing %q in Category 0 evolution plan:\n%s", want, txt)
		}
	}
}

func TestEvolutionGraduationEffortScoreAndRanking(t *testing.T) {
	promText := `
# HELP gcp_bridge_graduation_ops_total Total bridge operations classified by Stage 3 native GCP graduation complexity class.
# TYPE gcp_bridge_graduation_ops_total counter
gcp_bridge_graduation_ops_total{bridge="aws-dynamodb",source_op="healthz",complexity_class="trivial_1to1"} 0
gcp_bridge_graduation_ops_total{bridge="aws-dynamodb",source_op="GetItem",complexity_class="trivial_1to1"} 1000
gcp_bridge_graduation_ops_total{bridge="aws-dynamodb",source_op="PutItem",complexity_class="trivial_1to1"} 500
gcp_bridge_graduation_ops_total{bridge="aws-dynamodb",source_op="Query",complexity_class="moderate_query_or_batch"} 200
gcp_bridge_graduation_ops_total{bridge="aws-s3-advanced",source_op="GetObject",complexity_class="trivial_1to1"} 8000
gcp_bridge_graduation_ops_total{bridge="aws-s3-advanced",source_op="PutObject",complexity_class="trivial_1to1"} 2000
gcp_bridge_graduation_ops_total{bridge="aws-sqs-sns",source_op="SendMessage",complexity_class="trivial_1to1"} 300
gcp_bridge_graduation_ops_total{bridge="aws-sqs-sns",source_op="ReceiveMessage",complexity_class="stateful_or_complex"} 300
gcp_bridge_graduation_ops_total{bridge="secrets-config-kms",source_op="GetSecretValue",complexity_class="trivial_1to1"} 400
gcp_bridge_graduation_ops_total{bridge="secrets-config-kms",source_op="Decrypt",complexity_class="trivial_1to1"} 100
`
	samples, err := evolution.ParseGraduationPrometheus(promText)
	if err != nil {
		t.Fatalf("ParseGraduationPrometheus failed: %v", err)
	}
	if len(samples) != 10 {
		t.Fatalf("expected 10 parsed samples, got %d", len(samples))
	}

	plan := evolution.BuildWithOptions(&scanner.ScanResult{TargetPath: "/tmp/app"}, nil, evolution.Options{
		TargetStage:       "3",
		MetricsSource:     "snapshot.prom",
		GraduationSamples: samples,
	})
	if len(plan.GraduationRankings) != 4 {
		t.Fatalf("expected 4 ranked bridges, got %+v", plan.GraduationRankings)
	}

	// Expected scores:
	// aws-s3-advanced:     N_trivial=2 -> EffortScore=2, Traffic=10000, TrafficPerEffort=5000 -> Rank 1
	// secrets-config-kms:  N_trivial=2 -> EffortScore=2, Traffic=500,   TrafficPerEffort=250  -> Rank 2
	// aws-dynamodb:        N_trivial=2, N_moderate=1 -> EffortScore=2+3=5, Traffic=1700 -> Rank 3
	// aws-sqs-sns:         N_trivial=1, N_complex=1  -> EffortScore=1+8=9, Traffic=600  -> Rank 4
	r := plan.GraduationRankings
	if r[0].Bridge != "aws-s3-advanced" || r[0].EffortScore != 2 || r[0].TrafficPerEffort != 5000 {
		t.Fatalf("unexpected rank 1: %+v", r[0])
	}
	if r[1].Bridge != "secrets-config-kms" || r[1].EffortScore != 2 || r[1].TrafficPerEffort != 250 {
		t.Fatalf("unexpected rank 2: %+v", r[1])
	}
	if r[2].Bridge != "aws-dynamodb" || r[2].EffortScore != 5 || r[2].TrivialOps != 2 || r[2].ModerateOps != 1 {
		t.Fatalf("unexpected rank 3: %+v", r[2])
	}
	if r[3].Bridge != "aws-sqs-sns" || r[3].EffortScore != 9 || r[3].ComplexOps != 1 {
		t.Fatalf("unexpected rank 4: %+v", r[3])
	}

	md, err := evolution.Render(plan, "markdown")
	if err != nil {
		t.Fatalf("render markdown: %v", err)
	}
	for _, want := range []string{
		"Stage 3 Graduation Burn-Down Ranking",
		"EffortScore = 1*N_trivial + 3*N_moderate + 8*N_complex",
		"aws-s3-advanced",
		"resources_only",
	} {
		if !strings.Contains(string(md), want) {
			t.Fatalf("markdown missing %q:\n%s", want, string(md))
		}
	}

	js, err := evolution.Render(plan, "json")
	if err != nil {
		t.Fatalf("render json: %v", err)
	}
	if !strings.Contains(string(js), `"graduationRankings"`) || !strings.Contains(string(js), `"effortScore": 5`) {
		t.Fatalf("json missing expected graduation rankings:\n%s", string(js))
	}
}

func TestEvolutionPlanTierBRoutesDirectToCore(t *testing.T) {
	ms, err := manifests.Load("", ".")
	if err != nil {
		t.Fatalf("load manifests: %v", err)
	}
	res := &scanner.ScanResult{
		TargetPath: "/tmp/app",
		Findings: []scanner.Finding{
			{
				File:       "events.py",
				Line:       10,
				Language:   "python",
				BridgeID:   "aws-eventbridge-kinesis",
				BridgeSlug: "aws-eventbridge",
				Symbol:     "events.put_events",
				Verdict:    scanner.VerdictPassStage1,
			},
			{
				File:       "ai.ts",
				Line:       5,
				Language:   "typescript",
				BridgeID:   "genai-bedrock-aoai",
				BridgeSlug: "genai-bedrock-aoai",
				Symbol:     "BedrockRuntimeClient",
				Verdict:    scanner.VerdictPassStage1,
			},
		},
	}

	plan := evolution.Build(res, ms, "3")
	md, err := evolution.Render(plan, "markdown")
	if err != nil {
		t.Fatalf("render markdown: %v", err)
	}
	txt := string(md)
	if strings.Contains(txt, "tools/sdkgen") || strings.Contains(txt, "aws-eventbridge &") || strings.Contains(txt, "@cloud-migration-bridges/genai-bedrock-aoai") {
		t.Fatalf("retired Tier-B reference found in plan:\n%s", txt)
	}
	if !strings.Contains(txt, "cloud-migration-bridges-core (Stage 1 -> Stage 3 direct)") ||
		!strings.Contains(txt, "@cloud-migration-bridges/core (Stage 1 -> Stage 3 direct)") {
		t.Fatalf("expected core Stage 1 -> Stage 3 direct guidance in plan:\n%s", txt)
	}
}

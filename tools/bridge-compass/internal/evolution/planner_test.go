package evolution_test

import (
	"strings"
	"testing"

	"github.com/mdhedley/gcp-migration-bridges/tools/bridge-compass/internal/evolution"
	"github.com/mdhedley/gcp-migration-bridges/tools/bridge-compass/internal/manifests"
	"github.com/mdhedley/gcp-migration-bridges/tools/bridge-compass/internal/scanner"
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
	if !strings.Contains(txt, "gcp-migration-bridges") {
		t.Fatalf("missing gcp-migration-bridges wrapper package:\n%s", txt)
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

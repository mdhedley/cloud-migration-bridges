package report_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/report"
	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/scanner"
)

func TestRenderFormatsAndRejection(t *testing.T) {
	score := 100.0
	res := &scanner.ScanResult{
		TargetPath:   "/tmp/app",
		ScannedFiles: []string{"app.py"},
		Bridges: []scanner.BridgeSummary{
			{BridgeID: "aws-dynamodb", BridgeSlug: "aws-dynamodb", TerraformModule: "//terraform/modules/aws-dynamodb", FindingsCount: 1},
		},
		Findings: []scanner.Finding{
			{File: "app.py", Line: 2, Column: 1, BridgeID: "aws-dynamodb", BridgeSlug: "aws-dynamodb", Symbol: "put_item", Verdict: scanner.VerdictPassStage1, Recommendation: "ok"},
		},
		Summary: scanner.Summary{TotalFindings: 1, PassStage1: 1, ReadinessScore: &score},
	}

	js, err := report.Render(res, "json")
	if err != nil {
		t.Fatalf("json render: %v", err)
	}
	var parsed map[string]any
	if err := json.Unmarshal(js, &parsed); err != nil {
		t.Fatalf("invalid json: %v", err)
	}

	md, err := report.Render(res, "markdown")
	if err != nil || !strings.Contains(string(md), "# ") {
		t.Fatalf("markdown render failed: %v", err)
	}

	htmlOut, err := report.Render(res, "html")
	if err != nil || !strings.Contains(string(htmlOut), "<html") || !strings.Contains(string(htmlOut), "<table") {
		t.Fatalf("html render failed: %v", err)
	}

	if _, err := report.Render(res, "bogus"); err == nil {
		t.Fatalf("expected error for bogus format")
	}
}

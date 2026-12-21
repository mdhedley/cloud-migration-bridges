package report

import (
	"bytes"
	"fmt"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/scanner"
)

// RenderMarkdown produces a structured Markdown readiness report.
func RenderMarkdown(res *scanner.ScanResult) []byte {
	var buf bytes.Buffer
	buf.WriteString("# `bridge-compass` Readiness Report\n\n")
	fmt.Fprintf(&buf, "- **Target Path**: `%s`\n", res.TargetPath)
	if res.ManifestSource != "" {
		fmt.Fprintf(&buf, "- **Manifests**: `%s` (sha256: `%s`)\n", res.ManifestSource, res.ManifestSHA256)
	}
	fmt.Fprintf(&buf, "- **Scanned Files**: %d\n", len(res.ScannedFiles))
	if res.RuntimeProfile != nil {
		fmt.Fprintf(&buf, "- **Runtime Profile**: `%s` (%d records, %d observed requests, %d runtime findings)\n",
			res.RuntimeProfile.ProfilePath,
			res.RuntimeProfile.RecordsProcessed,
			res.RuntimeProfile.TotalObservedRequests,
			res.Summary.RuntimeFindings,
		)
	}
	fmt.Fprintf(&buf, "- **Readiness Score**: %s\n\n", res.Summary.ReadinessScoreString())

	buf.WriteString("## Verdict Summary\n\n")
	buf.WriteString("| Verdict | Count |\n|---|---:|\n")
	fmt.Fprintf(&buf, "| `PASS_NATIVE_GCP` | %d |\n", res.Summary.PassNativeGCP)
	fmt.Fprintf(&buf, "| `PASS_STAGE1` | %d |\n", res.Summary.PassStage1)
	fmt.Fprintf(&buf, "| `WARN_CONFIG_OR_SCALE` | %d |\n", res.Summary.WarnConfigOrScale)
	fmt.Fprintf(&buf, "| `BLOCKER_UNSUPPORTED` | %d |\n", res.Summary.BlockerUnsupported)
	fmt.Fprintf(&buf, "| `UNKNOWN_UNVERIFIED` | %d |\n", res.Summary.UnknownUnverified)
	fmt.Fprintf(&buf, "| **Total** | **%d** |\n\n", res.Summary.TotalFindings)

	if res.RuntimeProfile != nil {
		buf.WriteString("## Runtime Profile Merge\n\n")
		if len(res.RuntimeProfile.DynamicExprSkeletons) > 0 {
			fmt.Fprintf(&buf, "- **Dynamic Expression Skeletons**: `%s`\n", strings.Join(res.RuntimeProfile.DynamicExprSkeletons, "`, `"))
		}
		if len(res.RuntimeProfile.DynamicSQLSkeletons) > 0 {
			fmt.Fprintf(&buf, "- **Dynamic SQL Skeletons**: `%s`\n", strings.Join(res.RuntimeProfile.DynamicSQLSkeletons, "`, `"))
		}
		if len(res.RuntimeProfile.SemanticGuardsHit) > 0 {
			fmt.Fprintf(&buf, "- **Semantic Guards Triggered**: `%s`\n", strings.Join(res.RuntimeProfile.SemanticGuardsHit, "`, `"))
		}
		if len(res.RuntimeProfile.UnmappedFeaturesHit) > 0 {
			fmt.Fprintf(&buf, "- **Unmapped Features Triggered**: `%s`\n", strings.Join(res.RuntimeProfile.UnmappedFeaturesHit, "`, `"))
		}
		buf.WriteString("\n")
	}

	buf.WriteString("## Detected Bridges\n\n")
	if len(res.Bridges) == 0 {
		buf.WriteString("_No AWS/Azure SDK or IaC references detected._\n\n")
	} else {
		buf.WriteString("| Bridge Slug | Manifest ID | Terraform Module | Findings |\n|---|---|---|---:|\n")
		for _, b := range res.Bridges {
			fmt.Fprintf(&buf, "| `%s` | `%s` | `%s` | %d |\n", b.BridgeSlug, b.BridgeID, b.TerraformModule, b.FindingsCount)
		}
		buf.WriteString("\n")
	}

	buf.WriteString("## Findings\n\n")
	if len(res.Findings) == 0 {
		buf.WriteString("_Zero findings._\n")
	} else {
		buf.WriteString("| File | Line | Source | Verdict | Bridge | Symbol | Recommendation |\n|---|---:|---|---|---|---|---|\n")
		for _, f := range res.Findings {
			src := f.Source
			if src == "" {
				src = "static"
			}
			fmt.Fprintf(&buf, "| `%s` | %d | `%s` | `%s` | `%s` | `%s` | %s |\n",
				f.File, f.Line, src, f.Verdict, f.BridgeSlug, f.Symbol, f.Recommendation)
		}
	}

	return buf.Bytes()
}

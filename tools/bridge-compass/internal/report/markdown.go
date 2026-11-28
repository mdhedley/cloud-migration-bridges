package report

import (
	"bytes"
	"fmt"

	"github.com/mdhedley/gcp-migration-bridges/tools/bridge-compass/internal/scanner"
)

// RenderMarkdown produces a structured Markdown readiness report.
func RenderMarkdown(res *scanner.ScanResult) []byte {
	var buf bytes.Buffer
	buf.WriteString("# `bridge-compass` Readiness Report\n\n")
	fmt.Fprintf(&buf, "- **Target Path**: `%s`\n", res.TargetPath)
	fmt.Fprintf(&buf, "- **Scanned Files**: %d\n", len(res.ScannedFiles))
	fmt.Fprintf(&buf, "- **Readiness Score**: %.1f%%\n\n", res.Summary.ReadinessScore)

	buf.WriteString("## Verdict Summary\n\n")
	buf.WriteString("| Verdict | Count |\n|---|---:|\n")
	fmt.Fprintf(&buf, "| `PASS_NATIVE_GCP` | %d |\n", res.Summary.PassNativeGCP)
	fmt.Fprintf(&buf, "| `PASS_STAGE1` | %d |\n", res.Summary.PassStage1)
	fmt.Fprintf(&buf, "| `WARN_CONFIG_OR_SCALE` | %d |\n", res.Summary.WarnConfigOrScale)
	fmt.Fprintf(&buf, "| `BLOCKER_UNSUPPORTED` | %d |\n", res.Summary.BlockerUnsupported)
	fmt.Fprintf(&buf, "| **Total** | **%d** |\n\n", res.Summary.TotalFindings)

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
		buf.WriteString("| File | Line | Verdict | Bridge | Symbol | Recommendation |\n|---|---:|---|---|---|---|\n")
		for _, f := range res.Findings {
			fmt.Fprintf(&buf, "| `%s` | %d | `%s` | `%s` | `%s` | %s |\n",
				f.File, f.Line, f.Verdict, f.BridgeSlug, f.Symbol, f.Recommendation)
		}
	}

	return buf.Bytes()
}

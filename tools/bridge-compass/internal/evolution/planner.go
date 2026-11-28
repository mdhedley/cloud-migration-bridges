package evolution

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/mdhedley/gcp-migration-bridges/tools/bridge-compass/internal/manifests"
	"github.com/mdhedley/gcp-migration-bridges/tools/bridge-compass/internal/scanner"
)

// PlanStep represents a Stage 1 -> Stage 2 -> Stage 3 evolution entry for a call site.
type PlanStep struct {
	File                  string `json:"file"`
	Line                  int    `json:"line"`
	Language              string `json:"language"`
	BridgeID              string `json:"bridgeId"`
	BridgeSlug            string `json:"bridgeSlug"`
	Symbol                string `json:"symbol"`
	Verdict               string `json:"verdict"`
	Stage1Topology        string `json:"stage1Topology"`
	Stage2WrapperPackage  string `json:"stage2WrapperPackage"`
	AuditHelper           string `json:"auditHelper"`
	NativeEscapeHatchType string `json:"nativeEscapeHatchType"`
	Stage3Topology        string `json:"stage3Topology"`
}

// Plan represents the full Stage 1 -> Stage 2 -> Stage 3 migration checklist.
type Plan struct {
	TargetPath  string     `json:"targetPath"`
	TargetStage string     `json:"targetStage"`
	Steps       []PlanStep `json:"steps"`
}

// ValidateTargetStage verifies that targetStage is one of 1, 2, 3, or all.
func ValidateTargetStage(targetStage string) error {
	switch strings.ToLower(strings.TrimSpace(targetStage)) {
	case "1", "2", "3", "all":
		return nil
	default:
		return fmt.Errorf("invalid target-stage %q (expected 1, 2, 3, or all)", targetStage)
	}
}

// Build constructs a deterministic evolution Plan from scan findings and manifests.
func Build(res *scanner.ScanResult, ms []manifests.Manifest, targetStage string) *Plan {
	targetStage = strings.ToLower(strings.TrimSpace(targetStage))
	if targetStage == "" {
		targetStage = "all"
	}
	byID := make(map[string]manifests.Manifest, len(ms))
	for _, m := range ms {
		byID[m.BridgeID] = m
	}

	steps := make([]PlanStep, 0, len(res.Findings))
	for _, f := range res.Findings {
		if f.BridgeID == "native-gcp" {
			continue
		}
		wrapperPkg := wrapperPackageFor(f.Language, f.BridgeSlug, byID[f.BridgeID])
		escapeType := nativeEscapeFor(f.Language, byID[f.BridgeID])
		steps = append(steps, PlanStep{
			File:                  f.File,
			Line:                  f.Line,
			Language:              f.Language,
			BridgeID:              f.BridgeID,
			BridgeSlug:            f.BridgeSlug,
			Symbol:                f.Symbol,
			Verdict:               f.Verdict,
			Stage1Topology:        "sidecar_spec",
			Stage2WrapperPackage:  wrapperPkg,
			AuditHelper:           auditHelperFor(f.Language),
			NativeEscapeHatchType: escapeType,
			Stage3Topology:        "resources_only",
		})
	}

	sort.Slice(steps, func(i, j int) bool {
		if steps[i].File != steps[j].File {
			return steps[i].File < steps[j].File
		}
		if steps[i].Line != steps[j].Line {
			return steps[i].Line < steps[j].Line
		}
		return steps[i].Symbol < steps[j].Symbol
	})

	return &Plan{
		TargetPath:  res.TargetPath,
		TargetStage: targetStage,
		Steps:       steps,
	}
}

// Render formats the Plan as Markdown or JSON.
func Render(plan *Plan, format string) ([]byte, error) {
	switch strings.ToLower(strings.TrimSpace(format)) {
	case "json":
		b, err := json.MarshalIndent(plan, "", "  ")
		if err != nil {
			return nil, err
		}
		return append(b, '\n'), nil
	case "markdown", "md", "":
		return renderMarkdown(plan), nil
	default:
		return nil, fmt.Errorf("unsupported format %q (expected markdown or json)", format)
	}
}

func renderMarkdown(plan *Plan) []byte {
	var buf bytes.Buffer
	buf.WriteString("# `bridge-compass` Stage 1 -> Stage 2 -> Stage 3 Evolution Plan\n\n")
	fmt.Fprintf(&buf, "- **Target**: `%s`\n", plan.TargetPath)
	fmt.Fprintf(&buf, "- **Target Stage**: `%s`\n", plan.TargetStage)
	buf.WriteString("- **Stage 1 Topology**: `deployment_topology = \"sidecar_spec\"` (`SCHEMA_MODE=BILINGUAL_NATIVE`, `AUTH_MODE=FEDERATED_PRINCIPAL`)\n")
	buf.WriteString("- **Stage 3 Retirement Topology**: `deployment_topology = \"resources_only\"` (retires Stage 1 sidecar compute with zero data migration)\n\n")

	if len(plan.Steps) == 0 {
		buf.WriteString("_No Stage 1 -> Stage 2 -> Stage 3 call-site steps required._\n")
		return buf.Bytes()
	}

	buf.WriteString("## Call-Site Evolution Checklist\n\n")
	buf.WriteString("| Location | Bridge | Symbol | Stage 2 Wrapper Package | Audit Helper | Stage 3 Escape Hatch | Stage 3 Topology |\n")
	buf.WriteString("|---|---|---|---|---|---|---|\n")
	for _, s := range plan.Steps {
		fmt.Fprintf(&buf, "| `%s:%d` | `%s` | `%s` | `%s` | `%s` | `%s` | `%s` |\n",
			s.File, s.Line, s.BridgeSlug, s.Symbol, s.Stage2WrapperPackage, s.AuditHelper, s.NativeEscapeHatchType, s.Stage3Topology)
	}
	return buf.Bytes()
}

func wrapperPackageFor(lang, slug string, m manifests.Manifest) string {
	if id, ok := m.SDKIdentifiers.ByLanguage(lang); ok && id.Stage2WrapperPackage != "" {
		return id.Stage2WrapperPackage
	}
	switch strings.ToLower(lang) {
	case "python":
		return "gcp-migration-bridges-" + slug
	case "typescript", "javascript":
		return "@gcp-migration-bridges/" + slug
	case "java":
		return "dev.gcpbridges:" + slug
	case "csharp":
		parts := strings.Split(slug, "-")
		for i, p := range parts {
			if len(p) > 0 {
				parts[i] = strings.ToUpper(p[:1]) + p[1:]
			}
		}
		return "GcpMigrationBridges." + strings.Join(parts, ".")
	case "go":
		return "github.com/mdhedley/gcp-migration-bridges/sdks/go/" + strings.ReplaceAll(slug, "-", "")
	default:
		return "gcp-migration-bridges-" + slug
	}
}

func nativeEscapeFor(lang string, m manifests.Manifest) string {
	if id, ok := m.SDKIdentifiers.ByLanguage(lang); ok && id.NativeEscapeHatchType != "" {
		return id.NativeEscapeHatchType
	}
	return ".native"
}

func auditHelperFor(lang string) string {
	switch strings.ToLower(lang) {
	case "python":
		return "with_audit_actor"
	case "typescript", "javascript", "java":
		return "withAuditActor"
	case "csharp", "go":
		return "WithAuditActor"
	default:
		return "with_audit_actor"
	}
}

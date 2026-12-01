package evolution

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/manifests"
	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/scanner"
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

// Category0Graduation captures Category 0 native GCP graduation guidance for a bridge.
type Category0Graduation struct {
	BridgeID        string `json:"bridgeId"`
	BridgeSlug      string `json:"bridgeSlug"`
	LifecycleStatus string `json:"lifecycleStatus"`
	TargetService   string `json:"targetService"`
	MinSDKVersion   string `json:"minSdkVersion,omitempty"`
	GuidePath       string `json:"guidePath"`
	Stage3Topology  string `json:"stage3Topology"`
	SupportSLA      string `json:"supportSla"`
}

// Options configures evolution Plan construction.
type Options struct {
	TargetStage       string
	ToCategory0       bool
	MetricsSource     string
	GraduationSamples []GraduationOpSample
}

// Plan represents the full Stage 1 -> Stage 3 (optional Stage 2) migration checklist.
type Plan struct {
	TargetPath           string                   `json:"targetPath"`
	TargetStage          string                   `json:"targetStage"`
	ToCategory0          bool                     `json:"toCategory0,omitempty"`
	MetricsSource        string                   `json:"metricsSource,omitempty"`
	GraduationRankings   []ServiceGraduationScore `json:"graduationRankings,omitempty"`
	Category0Graduations []Category0Graduation    `json:"category0Graduations,omitempty"`
	Steps                []PlanStep               `json:"steps"`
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
	return BuildWithOptions(res, ms, Options{TargetStage: targetStage})
}

// BuildWithOptions constructs a deterministic evolution Plan with optional Category 0 graduation guidance.
func BuildWithOptions(res *scanner.ScanResult, ms []manifests.Manifest, opts Options) *Plan {
	targetStage := strings.ToLower(strings.TrimSpace(opts.TargetStage))
	if targetStage == "" {
		targetStage = "all"
	}
	byID := make(map[string]manifests.Manifest, len(ms))
	for _, m := range ms {
		byID[m.BridgeID] = m
	}

	steps := make([]PlanStep, 0, len(res.Findings))
	seenGraduations := make(map[string]Category0Graduation)
	for _, f := range res.Findings {
		if f.BridgeID == "native-gcp" {
			continue
		}
		m := byID[f.BridgeID]
		wrapperPkg := wrapperPackageFor(f.Language, f.BridgeSlug, m)
		escapeType := nativeEscapeFor(f.Language, m)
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

		if opts.ToCategory0 || m.LifecycleStatus == "maintenance_category0_available" {
			if _, ok := seenGraduations[f.BridgeSlug]; !ok {
				seenGraduations[f.BridgeSlug] = buildCategory0Graduation(f.BridgeID, f.BridgeSlug, m)
			}
		}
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

	graduations := make([]Category0Graduation, 0, len(seenGraduations))
	for _, g := range seenGraduations {
		graduations = append(graduations, g)
	}
	sort.Slice(graduations, func(i, j int) bool {
		return graduations[i].BridgeSlug < graduations[j].BridgeSlug
	})

	return &Plan{
		TargetPath:           res.TargetPath,
		TargetStage:          targetStage,
		ToCategory0:          opts.ToCategory0,
		MetricsSource:        opts.MetricsSource,
		GraduationRankings:   ComputeGraduationRankings(opts.GraduationSamples),
		Category0Graduations: graduations,
		Steps:                steps,
	}
}

func buildCategory0Graduation(bridgeID, bridgeSlug string, m manifests.Manifest) Category0Graduation {
	lifecycle := strings.TrimSpace(m.LifecycleStatus)
	if lifecycle == "" {
		lifecycle = "active"
	}
	targetService := "Native Google Cloud SDK (Stage 1 -> Stage 3 cutover)"
	minSDK := ""
	guidePath := "docs/playbooks/stage1-to-stage3-evolution.md"
	if m.Category0Target != nil {
		if strings.TrimSpace(m.Category0Target.TargetService) != "" {
			targetService = m.Category0Target.TargetService
		}
		minSDK = strings.TrimSpace(m.Category0Target.MinSDKVersion)
		if strings.TrimSpace(m.Category0Target.GuidePath) != "" {
			guidePath = m.Category0Target.GuidePath
		}
	}
	return Category0Graduation{
		BridgeID:        bridgeID,
		BridgeSlug:      bridgeSlug,
		LifecycleStatus: lifecycle,
		TargetService:   targetService,
		MinSDKVersion:   minSDK,
		GuidePath:       guidePath,
		Stage3Topology:  "resources_only",
		SupportSLA:      "12 months (or 2 minor release cycles) security and bug-fix support",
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
	buf.WriteString("- **Recommended Default Path**: `Stage 1 -> Stage 3` (`deployment_topology = \"resources_only\"`, with Stage 2 optional for high-call-density Tier-A packages or `sdks/*/core` config/audit helpers)\n")
	buf.WriteString("- **Stage 1 Topology**: `deployment_topology = \"sidecar_spec\"` (`SCHEMA_MODE=BILINGUAL_NATIVE`, `AUTH_MODE=FEDERATED_PRINCIPAL`)\n")
	buf.WriteString("- **Stage 3 Retirement Topology**: `deployment_topology = \"resources_only\"` (retires Stage 1 sidecar compute with zero data migration)\n\n")

	if len(plan.GraduationRankings) > 0 {
		buf.WriteString("## Stage 3 Graduation Burn-Down Ranking\n\n")
		if plan.MetricsSource != "" {
			fmt.Fprintf(&buf, "- **Metrics Source**: `%s`\n", plan.MetricsSource)
		}
		buf.WriteString("- **EffortScore Formula**: `EffortScore = 1*N_trivial + 3*N_moderate + 8*N_complex` (ranked by lowest EffortScore, then highest traffic per effort point)\n\n")
		buf.WriteString("| Rank | Bridge | Trivial (1x) | Moderate (3x) | Complex (8x) | EffortScore | Observed Traffic | Traffic / Effort | Target Topology | Recommendation |\n")
		buf.WriteString("|---:|---|---:|---:|---:|---:|---:|---:|---|---|\n")
		for _, g := range plan.GraduationRankings {
			fmt.Fprintf(&buf, "| %d | `%s` | %d | %d | %d | %d | %.0f | %.2f | `%s` | %s |\n",
				g.Rank, g.Bridge, g.TrivialOps, g.ModerateOps, g.ComplexOps,
				g.EffortScore, g.TotalTraffic, g.TrafficPerEffort, g.Stage3Topology, g.RecommendedAction)
		}
		buf.WriteString("\n")
	}

	if plan.ToCategory0 || len(plan.Category0Graduations) > 0 {
		buf.WriteString("## Category 0 Native GCP Graduation Checklist\n\n")
		if len(plan.Category0Graduations) == 0 {
			buf.WriteString("- No bridged services detected; cut over directly to native Google Cloud SDKs (`deployment_topology = \"resources_only\"`).\n\n")
		} else {
			buf.WriteString("| Bridge | Lifecycle | Native Category 0 Target | Min SDK | Guide | Retirement Topology | Support SLA |\n")
			buf.WriteString("|---|---|---|---|---|---|---|\n")
			for _, g := range plan.Category0Graduations {
				minVer := g.MinSDKVersion
				if minVer == "" {
					minVer = "latest"
				}
				fmt.Fprintf(&buf, "| `%s` | `%s` | %s | `%s` | `%s` | `%s` | %s |\n",
					g.BridgeSlug, g.LifecycleStatus, g.TargetService, minVer, g.GuidePath, g.Stage3Topology, g.SupportSLA)
			}
			buf.WriteString("\n")
		}
	}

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

func isTierBSlug(slug string) bool {
	switch slug {
	case "aws-eventbridge", "aws-kinesis", "azure-eventgrid", "azure-eventhubs",
		"serverless-runtime-shims", "genai-bedrock-aoai", "workflows-stepfunctions", "identity-cognito-entra":
		return true
	default:
		return false
	}
}

func wrapperPackageFor(lang, slug string, m manifests.Manifest) string {
	if id, ok := m.SDKIdentifiers.ByLanguage(lang); ok && id.Stage2WrapperPackage != "" {
		return id.Stage2WrapperPackage
	}
	if isTierBSlug(slug) {
		switch strings.ToLower(lang) {
		case "python":
			return "cloud-migration-bridges-core (Stage 1 -> Stage 3 direct)"
		case "typescript", "javascript":
			return "@cloud-migration-bridges/core (Stage 1 -> Stage 3 direct)"
		case "java":
			return "io.github.mdhedley:core (Stage 1 -> Stage 3 direct)"
		case "csharp":
			return "CloudMigrationBridges.Core (Stage 1 -> Stage 3 direct)"
		case "go":
			return "github.com/mdhedley/cloud-migration-bridges/sdks/go/core (Stage 1 -> Stage 3 direct)"
		default:
			return "cloud-migration-bridges-core (Stage 1 -> Stage 3 direct)"
		}
	}
	switch strings.ToLower(lang) {
	case "python":
		return "cloud-migration-bridges-" + slug
	case "typescript", "javascript":
		return "@cloud-migration-bridges/" + slug
	case "java":
		return "io.github.mdhedley:" + slug
	case "csharp":
		parts := strings.Split(slug, "-")
		for i, p := range parts {
			if len(p) > 0 {
				parts[i] = strings.ToUpper(p[:1]) + p[1:]
			}
		}
		return "CloudMigrationBridges." + strings.Join(parts, ".")
	case "go":
		return "github.com/mdhedley/cloud-migration-bridges/sdks/go/" + strings.ReplaceAll(slug, "-", "")
	default:
		return "cloud-migration-bridges-" + slug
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

package terraform

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/scanner"
)

// DefaultModuleRef is the fallback Git ref pinned on generated Terraform module sources
// when Options.ModuleRef is empty.
const DefaultModuleRef = "v0.5.1"

// Options controls Terraform starter configuration generation.
type Options struct {
	OutDir    string
	Topology  string
	ModuleRef string
}

// Generate writes terraform fmt-compliant starter HCL files for discovered bridges.
func Generate(res *scanner.ScanResult, opts Options) ([]string, error) {
	if strings.TrimSpace(opts.OutDir) == "" {
		return nil, fmt.Errorf("output directory is required")
	}
	topo := strings.TrimSpace(opts.Topology)
	if topo == "" {
		topo = "sidecar_spec"
	}
	switch topo {
	case "sidecar_spec", "cloud_run_internal", "resources_only":
	default:
		return nil, fmt.Errorf("invalid topology %q (expected sidecar_spec, cloud_run_internal, or resources_only)", opts.Topology)
	}
	ref := strings.TrimSpace(opts.ModuleRef)
	if ref == "" {
		ref = DefaultModuleRef
	}
	if strings.ContainsAny(ref, "\r\n\t \"") {
		return nil, fmt.Errorf("invalid module ref %q: must not contain whitespace or quotes", opts.ModuleRef)
	}
	if err := os.MkdirAll(opts.OutDir, 0o755); err != nil {
		return nil, fmt.Errorf("create output directory %q: %w", opts.OutDir, err)
	}

	slugSet := make(map[string]bool)
	for _, b := range res.Bridges {
		if b.BridgeID == "native-gcp" || b.BridgeSlug == "firestore-mongodb" || b.BridgeSlug == "" {
			continue
		}
		slugSet[b.BridgeSlug] = true
	}
	slugs := make([]string, 0, len(slugSet))
	for s := range slugSet {
		slugs = append(slugs, s)
	}
	sort.Strings(slugs)

	files := map[string]string{
		"versions.tf":  renderVersionsTF(),
		"variables.tf": renderVariablesTF(topo),
		"main.tf":      renderMainTF(slugs, ref),
		"outputs.tf":   renderOutputsTF(slugs),
	}

	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	sort.Strings(names)

	written := make([]string, 0, len(names))
	for _, name := range names {
		p := filepath.Join(opts.OutDir, name)
		if err := os.WriteFile(p, []byte(files[name]), 0o644); err != nil {
			return nil, fmt.Errorf("write %s: %w", p, err)
		}
		written = append(written, p)
	}
	return written, nil
}

func renderVersionsTF() string {
	return `terraform {
  required_version = ">= 1.9.0"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 6.0"
    }
  }
}
`
}

func renderVariablesTF(defaultTopology string) string {
	return fmt.Sprintf(`variable "project_id" {
  type        = string
  description = "Target Google Cloud project ID."
}

variable "region" {
  type        = string
  description = "Primary Google Cloud region."
  default     = "us-central1"
}

variable "name_prefix" {
  type        = string
  description = "Resource name prefix for bridge deployments."
  default     = "app"
}

variable "deployment_topology" {
  type        = string
  description = "Stage 1/2/3 bridge deployment topology (sidecar_spec, cloud_run_internal, or resources_only)."
  default     = %q
}

variable "auth_mode" {
  type        = string
  description = "Bridge authentication mode (FEDERATED_PRINCIPAL, VERIFIED_HMAC_MAPPING, or WORKLOAD_PASSTHROUGH)."
  default     = "FEDERATED_PRINCIPAL"
}

variable "workload_sa_email" {
  type        = string
  description = "Service account email for the application workload."
  default     = null
}
`, defaultTopology)
}

func snakeSlug(slug string) string {
	return strings.ReplaceAll(slug, "-", "_")
}

func renderMainTF(slugs []string, moduleRef string) string {
	if len(slugs) == 0 {
		return "# No Stage 1 bridge modules required for scanned workload.\n"
	}
	var buf bytes.Buffer
	for i, slug := range slugs {
		if i > 0 {
			buf.WriteString("\n")
		}
		modName := snakeSlug(slug)
		fmt.Fprintf(&buf, "module %q {\n", modName)
		fmt.Fprintf(&buf, "  source = %q\n\n", "github.com/mdhedley/cloud-migration-bridges//terraform/modules/"+slug+"?ref="+moduleRef)
		buf.WriteString("  project_id          = var.project_id\n")
		buf.WriteString("  region              = var.region\n")
		buf.WriteString("  name_prefix         = var.name_prefix\n")
		buf.WriteString("  deployment_topology = var.deployment_topology\n")
		buf.WriteString("  auth_mode           = var.auth_mode\n")
		buf.WriteString("  schema_mode         = \"BILINGUAL_NATIVE\"\n")
		buf.WriteString("  auto_provision_dev  = false\n")
		buf.WriteString("  workload_sa_email   = var.workload_sa_email\n")
		buf.WriteString("}\n")
	}
	return buf.String()
}

func renderOutputsTF(slugs []string) string {
	if len(slugs) == 0 {
		return `output "app_env_vars" {
  description = "Merged Stage 1/2 application environment variables across discovered bridges."
  value       = {}
}

output "stage2_sdk_config" {
  description = "Stage 2 SDK evolution configuration per bridge."
  value       = {}
}
`
	}

	var buf bytes.Buffer
	buf.WriteString("output \"app_env_vars\" {\n")
	buf.WriteString("  description = \"Merged Stage 1/2 application environment variables across discovered bridges.\"\n")
	if len(slugs) == 1 {
		fmt.Fprintf(&buf, "  value       = module.%s.app_env_vars\n", snakeSlug(slugs[0]))
	} else {
		buf.WriteString("  value = merge(\n")
		for _, slug := range slugs {
			fmt.Fprintf(&buf, "    module.%s.app_env_vars,\n", snakeSlug(slug))
		}
		buf.WriteString("  )\n")
	}
	buf.WriteString("}\n\n")

	maxLen := 0
	for _, slug := range slugs {
		if l := len(snakeSlug(slug)); l > maxLen {
			maxLen = l
		}
	}

	buf.WriteString("output \"stage2_sdk_config\" {\n")
	buf.WriteString("  description = \"Stage 2 SDK evolution configuration per bridge.\"\n")
	buf.WriteString("  value = {\n")
	for _, slug := range slugs {
		mod := snakeSlug(slug)
		pad := strings.Repeat(" ", maxLen-len(mod))
		fmt.Fprintf(&buf, "    %s%s = module.%s.stage2_sdk_config\n", mod, pad, mod)
	}
	buf.WriteString("  }\n")
	buf.WriteString("}\n")
	return buf.String()
}

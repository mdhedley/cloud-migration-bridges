// Package terraform generates terraform fmt-compliant starter HCL files
// (versions.tf, variables.tf, main.tf, outputs.tf) referencing detected bridge
// Terraform modules for sidecar_spec, cloud_run_internal, or resources_only
// topologies.
//
// Key exports:
//   - Options and Generate
package terraform

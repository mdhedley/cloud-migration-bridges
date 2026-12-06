// Package main implements the bridge-compass CLI for migration readiness
// scanning, sanitized capture replay, pre-flight deployment verification,
// starter Terraform HCL generation, and Stage 1 to Stage 3 evolution planning.
//
// Subcommands:
//   - scan: analyze source repositories and IaC for bridge readiness
//   - replay: replay sanitized captures against a target bridge and export repros
//   - doctor: run 6-stage pre-flight deployment verification checks
//   - init-terraform: generate starter HCL referencing bridge Terraform modules
//   - plan-evolution: generate deterministic Stage 1 -> Stage 2 -> Stage 3 plans
//   - version: print the CLI release version (overridable via main.Version)
package main

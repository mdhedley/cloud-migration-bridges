// Package cpguard implements the control-plane operation guard for Stage 1
// migration bridges. It enforces Terraform DDL/lifecycle ownership in production
// (AUTO_PROVISION_DEV=false) while allowing idempotent verification of
// pre-provisioned resources and explicit opt-in dev provisioning/destruction.
package cpguard

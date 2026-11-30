# =============================================================================
# Canonical 6 Outputs (Delegated to ../_shared)
# =============================================================================

output "app_env_vars" {
  description = "Application runtime environment variables for AWS DynamoDB, Streams, and STS endpoints."
  value       = module.shared.app_env_vars
}

output "cloud_run_sidecar_container" {
  description = "Cloud Run v2 multi-container sidecar specification (null unless deployment_topology == \"sidecar_spec\")."
  value       = module.shared.cloud_run_sidecar_container
}

output "k8s_native_sidecar_spec" {
  description = "Hardened GKE 1.29+ native sidecar initContainer specification (null unless deployment_topology == \"sidecar_spec\")."
  value       = module.shared.k8s_native_sidecar_spec
}

output "internal_service_uri" {
  description = "Deterministic internal Cloud Run service URI (null unless deployment_topology == \"cloud_run_internal\")."
  value       = module.shared.internal_service_uri
}

output "stage2_sdk_config" {
  description = "Stage 2 SDK configuration map for in-process zero-downtime migration."
  value       = module.shared.stage2_sdk_config
}

output "gcp_resource_ids" {
  description = "Merged backing GCP database, Cloud Run, and audit bucket/sink resource IDs."
  value       = module.shared.gcp_resource_ids
}

# =============================================================================
# Supplementary Lifecycle Helper Outputs (Delegated to ../_shared)
# =============================================================================

output "app_container_depends_on" {
  description = "Cloud Run v2 app container depends_on list referencing the bridge sidecar container name in sidecar_spec topology, else empty list."
  value       = module.shared.app_container_depends_on
}

output "k8s_termination_grace_period_seconds" {
  description = "Recommended Kubernetes Pod terminationGracePeriodSeconds for GKE 1.29+ native sidecar pods in sidecar_spec topology, else null."
  value       = module.shared.k8s_termination_grace_period_seconds
}

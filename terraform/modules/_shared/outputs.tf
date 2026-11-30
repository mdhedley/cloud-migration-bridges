# =============================================================================
# Canonical 6 Outputs (Uniform Across All Composable Bridge Modules)
# =============================================================================

output "app_env_vars" {
  description = "Application runtime environment variables (Stage 1 proxy endpoints for sidecar_spec / cloud_run_internal, or native GCP configuration for resources_only)."
  value       = local.app_env_vars
}

output "cloud_run_sidecar_container" {
  description = "Cloud Run v2 multi-container sidecar definition (non-null only when deployment_topology == \"sidecar_spec\")."
  value       = local.cloud_run_sidecar_container
}

output "k8s_native_sidecar_spec" {
  description = "Hardened GKE 1.29+ native sidecar initContainer specification with restartPolicy = \"Always\" (non-null only when deployment_topology == \"sidecar_spec\")."
  value       = local.k8s_native_sidecar_spec
}

output "internal_service_uri" {
  description = "Plan-time-known deterministic VPC-internal Cloud Run service URI when deployment_topology == \"cloud_run_internal\", and null otherwise. See output.cloud_run_service_uri for the live GCP-assigned service URI populated after apply."
  value       = local.planned_internal_service_uri
}

output "stage2_sdk_config" {
  description = "Plan-time-known Stage 2 SDK configuration object emitted across all deployment topologies for zero-downtime Stage 1 -> Stage 2 -> Stage 3 evolution."
  value       = local.stage2_sdk_config
}

output "gcp_resource_ids" {
  description = "Map merging caller-provided backing GCP resource IDs with _shared-provisioned Cloud Run, audit bucket/sink, and custom IAM role identifiers."
  value = merge(
    var.gcp_resource_ids,
    var.deployment_topology == "cloud_run_internal" ? {
      internal_cloud_run_service = google_cloud_run_v2_service.internal[0].id
      internal_cloud_run_uri     = google_cloud_run_v2_service.internal[0].uri
    } : {},
    local.create_audit_sink ? {
      audit_log_bucket = google_logging_project_bucket_config.bridge_audit[0].id
      audit_log_sink   = google_logging_project_sink.bridge_audit[0].id
    } : {},
    var.enable_pubsub_seek_role ? {
      pubsub_seek_role = google_project_iam_custom_role.pubsub_seek[0].name
    } : {},
  )
}

# =============================================================================
# Supplementary Composition Helper Outputs (For Waves 1-4 Bridge Modules)
# =============================================================================

output "cloud_run_service_uri" {
  description = "Live GCP-assigned Cloud Run v2 service URI populated after apply when deployment_topology == \"cloud_run_internal\", and null otherwise."
  value       = var.deployment_topology == "cloud_run_internal" ? google_cloud_run_v2_service.internal[0].uri : null
}

output "audit_log_bucket_id" {
  description = "Provisioned Cloud Logging audit bucket ID when audit_profile != \"minimal\" and enable_immutable_audit_sink is true, else null."
  value       = local.create_audit_sink ? google_logging_project_bucket_config.bridge_audit[0].bucket_id : null
}

output "pubsub_seek_role_name" {
  description = "Full resource name (projects/<project>/roles/<role_id>) of the least-privilege custom Pub/Sub Seek IAM role when enable_pubsub_seek_role is true, else null."
  value       = var.enable_pubsub_seek_role ? google_project_iam_custom_role.pubsub_seek[0].name : null
}

output "effective_labels" {
  description = "Merged GCP FinOps and governance labels (user labels + managed-by, bridge-slug, deployment-topology, audit-profile)."
  value       = local.effective_labels
}

output "bridge_env_vars" {
  description = "Complete resolved bridge container runtime environment map."
  value       = local.bridge_container_env
}

output "workforce_principal_set" {
  description = "Formatted GCP Workforce Identity principalSet URI derived from workforce_identity_pool_id when set, else null."
  value       = local.workforce_principal_set
}

output "app_container_depends_on" {
  description = "Cloud Run v2 app container depends_on list referencing the bridge sidecar container name in sidecar_spec topology, else empty list."
  value       = local.app_container_depends_on
}

output "k8s_termination_grace_period_seconds" {
  description = "Recommended Kubernetes Pod terminationGracePeriodSeconds for GKE 1.29+ native sidecar pods in sidecar_spec topology, else null."
  value       = var.deployment_topology == "sidecar_spec" ? var.k8s_termination_grace_period_seconds : null
}

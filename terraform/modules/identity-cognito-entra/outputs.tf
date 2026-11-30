output "app_env_vars" {
  description = "Application runtime environment variables for AWS Cognito IDP, STS, and Microsoft Entra OIDC endpoints."
  value       = module.shared.app_env_vars
}

output "cloud_run_sidecar_container" {
  description = "Cloud Run v2 multi-container sidecar definition exposing HTTP :8094."
  value       = module.shared.cloud_run_sidecar_container
}

output "k8s_native_sidecar_spec" {
  description = "Hardened GKE 1.29+ native sidecar initContainer specification exposing HTTP :8094."
  value       = module.shared.k8s_native_sidecar_spec
}

output "internal_service_uri" {
  description = "Deterministic VPC-internal Cloud Run service URI when deployment_topology == cloud_run_internal."
  value       = module.shared.internal_service_uri
}

output "stage2_sdk_config" {
  description = "Stage 2 SDK configuration object for zero-downtime migration."
  value       = module.shared.stage2_sdk_config
}

output "gcp_resource_ids" {
  description = "Merged GCP resource IDs provisioned by this module and _shared."
  value       = module.shared.gcp_resource_ids
}

output "cloud_run_service_uri" {
  description = "Live GCP-assigned Cloud Run v2 service URI populated after apply."
  value       = module.shared.cloud_run_service_uri
}

output "audit_log_bucket_id" {
  description = "Provisioned Cloud Logging audit bucket ID."
  value       = module.shared.audit_log_bucket_id
}

output "effective_labels" {
  description = "Merged FinOps and governance labels."
  value       = module.shared.effective_labels
}

output "bridge_env_vars" {
  description = "Resolved bridge runtime environment map."
  value       = module.shared.bridge_env_vars
}

output "app_container_depends_on" {
  description = "Cloud Run v2 app container depends_on list referencing the bridge sidecar container name in sidecar_spec topology, else empty list."
  value       = module.shared.app_container_depends_on
}

output "k8s_termination_grace_period_seconds" {
  description = "Recommended Kubernetes Pod terminationGracePeriodSeconds for GKE 1.29+ native sidecar pods in sidecar_spec topology, else null."
  value       = module.shared.k8s_termination_grace_period_seconds
}

output "tenant_ids" {
  description = "Map of provisioned Identity Platform tenant resource IDs keyed by tenant key."
  value       = local.tenant_ids
}

output "oidc_idp_config_ids" {
  description = "Map of provisioned Identity Platform inbound OIDC IdP config resource IDs."
  value       = local.oidc_idp_config_ids
}

output "saml_idp_config_ids" {
  description = "Map of provisioned Identity Platform inbound SAML IdP config resource IDs."
  value       = local.saml_idp_config_ids
}

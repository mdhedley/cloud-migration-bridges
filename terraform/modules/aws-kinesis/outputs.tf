output "app_env_vars" {
  description = "Application runtime environment variables (AWS_ENDPOINT_URL_KINESIS, AWS_ENDPOINT_URL_CLOUDWATCH, AWS_ENDPOINT_URL_STS, or Stage 2 native config)."
  value       = module.shared.app_env_vars
}

output "cloud_run_sidecar_container" {
  description = "Cloud Run v2 multi-container sidecar definition (with h2c port 8087 and cpu_idle = false)."
  value       = module.shared.cloud_run_sidecar_container
}

output "k8s_native_sidecar_spec" {
  description = "Hardened GKE 1.29+ native sidecar initContainer specification."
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
  description = "Live Cloud Run v2 service URI populated after apply."
  value       = module.shared.cloud_run_service_uri
}

output "audit_log_bucket_id" {
  description = "Provisioned Cloud Logging audit bucket ID."
  value       = module.shared.audit_log_bucket_id
}

output "pubsub_seek_role_name" {
  description = "Least-privilege custom Pub/Sub Seek role name provisioned by _shared."
  value       = module.shared.pubsub_seek_role_name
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

output "stream_topic_ids" {
  description = "Map of AWS Kinesis stream names to backing Cloud Pub/Sub topic IDs."
  value       = { for k, t in google_pubsub_topic.stream : k => t.id }
}

output "shard_subscription_ids" {
  description = "Map of stream:consumer:shard keys to ordered, shard-filtered Pub/Sub subscription IDs."
  value       = { for k, s in google_pubsub_subscription.shard : k => s.id }
}

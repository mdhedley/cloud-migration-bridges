resource "google_workflows_workflow" "workflow" {
  for_each = var.workflows

  name                    = "${var.name_prefix}-${each.key}"
  project                 = var.project_id
  region                  = var.region
  description             = each.value.description
  source_contents         = each.value.source_contents
  service_account         = var.workload_sa_email
  call_log_level          = each.value.call_log_level
  crypto_key_name         = each.value.crypto_key_name
  execution_history_level = each.value.execution_history_level
  labels                  = module.shared.effective_labels
}

resource "google_cloud_tasks_queue" "distributed_map" {
  count = local.use_cloud_tasks ? 1 : 0

  name     = local.distributed_map_queue_name
  project  = var.project_id
  location = var.region

  rate_limits {
    max_dispatches_per_second = var.distributed_map_max_dispatches_per_second
    max_concurrent_dispatches = var.distributed_map_max_concurrent_dispatches
  }

  stackdriver_logging_config {
    sampling_ratio = var.audit_profile == "minimal" ? 0.0 : 1.0
  }
}

# Least-privilege Cloud Workflows & conditional Cloud Tasks IAM bindings (never admin/editor roles).
resource "google_project_iam_member" "workflows_invoker" {
  for_each = local.iam_members

  project = var.project_id
  role    = "roles/workflows.invoker"
  member  = each.value
}

resource "google_project_iam_member" "workflows_viewer" {
  for_each = local.iam_members

  project = var.project_id
  role    = "roles/workflows.viewer"
  member  = each.value
}

resource "google_project_iam_member" "cloudtasks_enqueuer" {
  for_each = local.use_cloud_tasks ? local.iam_members : toset([])

  project = var.project_id
  role    = "roles/cloudtasks.enqueuer"
  member  = each.value
}

module "shared" {
  source = "../_shared"

  project_id                      = var.project_id
  region                          = var.region
  name_prefix                     = var.name_prefix
  deployment_topology             = var.deployment_topology
  auth_mode                       = var.auth_mode
  workforce_identity_pool_id      = var.workforce_identity_pool_id
  oidc_jwks_uri                   = var.oidc_jwks_uri
  oidc_issuer                     = var.oidc_issuer
  sts_session_kms_key_id          = var.sts_session_kms_key_id
  audit_profile                   = var.audit_profile
  immutable_audit_retention_days  = var.immutable_audit_retention_days
  backend_profile                 = var.backend_profile
  schema_mode                     = var.schema_mode
  auto_provision_dev              = var.auto_provision_dev
  workload_sa_email               = var.workload_sa_email
  bridge_image_tag                = var.bridge_image_tag
  vpc_network_id                  = var.vpc_network_id
  workload_identity_pool_id       = var.workload_identity_pool_id
  vpc_subnetwork_id               = var.vpc_subnetwork_id
  manage_project_iam_audit_config = var.manage_project_iam_audit_config
  labels                          = var.labels

  bridge_slug                 = "workflows-stepfunctions"
  source_cloud                = "multi-cloud"
  bridge_image_registry       = var.bridge_image_registry
  listen_port                 = var.listen_port
  enable_immutable_audit_sink = var.enable_immutable_audit_sink
  allow_destructive_dev       = var.allow_destructive_dev
  audit_log_raw_keys          = var.audit_log_raw_keys
  audit_read_sample_rate      = var.audit_read_sample_rate
  oidc_audiences              = var.oidc_audiences
  direct_path_enabled         = var.direct_path_enabled
  audit_config_services       = local.audit_services

  app_env_var_keys = compact([
    "AWS_ENDPOINT_URL_SFN",
    var.enable_sts_broker ? "AWS_ENDPOINT_URL_STS" : "",
    var.enable_azure_trigger_adapter ? "AZURE_LOGICAPPS_TRIGGER_ENDPOINT" : "",
  ])

  extra_env_vars   = local.extra_env_vars
  gcp_resource_ids = local.bridge_resource_ids

  stage2_extra_config = {
    default_port                   = "8093"
    enable_sts_broker              = tostring(var.enable_sts_broker)
    enable_azure_trigger_adapter   = tostring(var.enable_azure_trigger_adapter)
    execution_idempotency_ttl_days = tostring(var.execution_idempotency_ttl_days)
    cloud_tasks_queue              = local.use_cloud_tasks ? "projects/${var.project_id}/locations/${var.region}/queues/${local.distributed_map_queue_name}" : ""
  }
}

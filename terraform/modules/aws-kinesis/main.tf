module "shared" {
  source = "../_shared"

  project_id                      = var.project_id
  region                          = var.region
  name_prefix                     = var.name_prefix
  deployment_topology             = var.deployment_topology
  auth_mode                       = var.auth_mode
  workforce_identity_pool_id      = var.workforce_identity_pool_id
  workload_identity_pool_id       = var.workload_identity_pool_id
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
  manage_project_iam_audit_config = var.manage_project_iam_audit_config
  vpc_subnetwork_id               = var.vpc_subnetwork_id
  labels                          = var.labels

  bridge_slug                         = "aws-kinesis"
  source_cloud                        = "aws"
  listen_port                         = var.listen_port
  enable_http2                        = var.enable_http2
  enable_immutable_audit_sink         = var.enable_immutable_audit_sink
  allow_destructive_dev               = var.allow_destructive_dev
  audit_log_raw_keys                  = var.audit_log_raw_keys
  audit_read_sample_rate              = var.audit_read_sample_rate
  audit_config_services               = local.audit_services
  oidc_audiences                      = var.oidc_audiences
  direct_path_enabled                 = var.direct_path_enabled
  enable_pubsub_seek_role             = true
  pubsub_seek_role_id                 = var.pubsub_seek_role_id
  pubsub_seek_subscription_ids        = local.shard_sub_names
  enable_pubsub_seek_subscription_iam = var.enable_pubsub_seek_subscription_iam

  app_env_var_keys = ["AWS_ENDPOINT_URL_KINESIS", "AWS_ENDPOINT_URL_CLOUDWATCH", "AWS_ENDPOINT_URL_STS"]
  extra_env_vars   = local.extra_env_vars
  gcp_resource_ids = local.provisioned_resource_ids
  stage2_extra_config = {
    virtual_shard_count = var.virtual_shard_count
    max_record_bytes    = var.max_record_bytes
    kpl_deaggregate     = var.kpl_deaggregate
    streams_json        = jsonencode(var.streams)
  }
}

# =============================================================================
# Cloud Pub/Sub Stream Topics & Shard-Filtered Ordered Subscriptions
# =============================================================================

resource "google_pubsub_topic" "stream" {
  for_each = local.streams_by_name

  project      = var.project_id
  name         = each.value.pubsub_topic_name
  kms_key_name = var.sts_session_kms_key_id
  labels       = module.shared.effective_labels
}

resource "google_pubsub_subscription" "shard" {
  for_each = local.shard_subscriptions

  project                    = var.project_id
  name                       = each.value.pubsub_sub_name
  topic                      = google_pubsub_topic.stream[each.value.stream_name].id
  filter                     = each.value.pubsub_filter
  enable_message_ordering    = true
  retain_acked_messages      = true
  message_retention_duration = each.value.retention_duration
  ack_deadline_seconds       = 60
  labels                     = module.shared.effective_labels

  expiration_policy {
    ttl = ""
  }
}

# =============================================================================
# Least-Privilege IAM Bindings for workload_sa_email
# =============================================================================

resource "google_pubsub_topic_iam_member" "stream_publisher" {
  for_each = local.create_workload_iam ? google_pubsub_topic.stream : {}

  project = var.project_id
  topic   = each.value.name
  role    = "roles/pubsub.publisher"
  member  = local.workload_sa_member
}

resource "google_pubsub_subscription_iam_member" "shard_subscriber" {
  for_each = local.create_workload_iam ? google_pubsub_subscription.shard : {}

  project      = var.project_id
  subscription = each.value.name
  role         = "roles/pubsub.subscriber"
  member       = local.workload_sa_member
}

resource "google_project_iam_member" "cloud_monitoring_metric_writer" {
  count = local.create_workload_iam && var.enable_cloud_monitoring_sink ? 1 : 0

  project = var.project_id
  role    = "roles/monitoring.metricWriter"
  member  = local.workload_sa_member
}

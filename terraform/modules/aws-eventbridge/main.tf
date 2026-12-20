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

  bridge_slug                 = "aws-eventbridge"
  source_cloud                = "aws"
  listen_port                 = var.listen_port
  enable_immutable_audit_sink = var.enable_immutable_audit_sink
  allow_destructive_dev       = var.allow_destructive_dev
  audit_log_raw_keys          = var.audit_log_raw_keys
  audit_read_sample_rate      = var.audit_read_sample_rate
  audit_config_services       = local.audit_services
  oidc_audiences              = var.oidc_audiences
  direct_path_enabled         = var.direct_path_enabled
  enable_pubsub_seek_role     = false

  app_env_var_keys = ["AWS_ENDPOINT_URL_EVENTBRIDGE", "AWS_ENDPOINT_URL_STS"]
  extra_env_vars   = local.extra_env_vars
  gcp_resource_ids = local.provisioned_resource_ids
  stage2_extra_config = {
    max_put_events_bytes          = var.max_put_events_bytes
    enable_gcs_archive            = var.enable_gcs_archive
    message_bus_ids_json          = jsonencode(local.message_bus_ids)
    compiled_cel_expressions_json = jsonencode(local.compiled_cel_expressions)
  }
}

# =============================================================================
# Eventarc Advanced Message Buses
# =============================================================================

resource "google_eventarc_message_bus" "bus" {
  for_each = local.eventarc_buses

  project         = var.project_id
  location        = var.region
  message_bus_id  = each.value.bus_id
  display_name    = coalesce(each.value.display_name, "AWS EventBridge bus ${each.key}")
  crypto_key_name = each.value.effective_kms
  labels          = module.shared.effective_labels

  logging_config {
    log_severity = var.audit_profile == "compliance_strict" ? "INFO" : "NOTICE"
  }

  depends_on = [google_kms_crypto_key_iam_member.eventarc_cmek_service_agent]
}

# =============================================================================
# Optional Pub/Sub Hybrid Buses & Archive Topic
# =============================================================================

resource "google_pubsub_topic" "hybrid_bus" {
  for_each = local.pubsub_hybrid_buses

  project      = var.project_id
  name         = each.value.pubsub_name
  kms_key_name = each.value.effective_kms
  labels       = module.shared.effective_labels

  depends_on = [google_kms_crypto_key_iam_member.pubsub_cmek_service_agent]
}

resource "google_pubsub_topic" "archive" {
  count = var.enable_gcs_archive ? 1 : 0

  project      = var.project_id
  name         = local.archive_topic_name
  kms_key_name = var.cmek_kms_key_id
  labels       = module.shared.effective_labels

  depends_on = [google_kms_crypto_key_iam_member.pubsub_cmek_service_agent]
}

# =============================================================================
# Eventarc Advanced Pipelines & CEL Enrollments
# =============================================================================

resource "google_eventarc_pipeline" "target" {
  for_each = local.rule_targets_by_key

  project         = var.project_id
  location        = var.region
  pipeline_id     = each.value.pipeline_id
  display_name    = "EventBridge rule ${each.value.rule_name} target ${each.value.target_id}"
  crypto_key_name = var.cmek_kms_key_id
  labels          = module.shared.effective_labels

  input_payload_format {
    json {}
  }

  destinations {
    topic    = each.value.type == "pubsub" ? each.value.uri : null
    workflow = each.value.type == "workflows" ? each.value.uri : null

    dynamic "http_endpoint" {
      for_each = contains(["http", "cloud_run"], each.value.type) ? [1] : []
      content {
        uri = each.value.uri
      }
    }
  }

  dynamic "mediations" {
    for_each = each.value.enable_aws_envelope_transform ? [1] : []
    content {
      transformation {
        transformation_template = local.aws_envelope_transform_template
      }
    }
  }

  retry_policy {
    max_attempts    = each.value.max_retry_attempts
    min_retry_delay = "1s"
    max_retry_delay = "60s"
  }

  depends_on = [google_kms_crypto_key_iam_member.eventarc_cmek_service_agent]
}

resource "google_eventarc_enrollment" "rule_target" {
  for_each = local.rule_targets_by_key

  project       = var.project_id
  location      = var.region
  enrollment_id = each.value.enrollment_id
  display_name  = "EventBridge ${each.value.rule_name} -> ${each.value.target_id}"
  message_bus   = google_eventarc_message_bus.bus[each.value.event_bus_name].id
  destination   = google_eventarc_pipeline.target[each.key].id
  cel_match     = each.value.enabled ? each.value.cel_match : "false"
  labels        = module.shared.effective_labels
}

# =============================================================================
# Least-Privilege IAM Bindings for workload_sa_email
# (Note: google_eventarc_message_bus_iam_member does not exist in google 8.12.0;
#  use project-scoped roles/eventarc.publisher & roles/eventarc.viewer.)
# =============================================================================

resource "google_project_iam_member" "eventarc_publisher" {
  count = local.create_workload_iam && length(local.eventarc_buses) > 0 ? 1 : 0

  project = var.project_id
  role    = "roles/eventarc.publisher"
  member  = local.workload_sa_member
}

resource "google_project_iam_member" "eventarc_viewer" {
  count = local.create_workload_iam && length(local.eventarc_buses) > 0 ? 1 : 0

  project = var.project_id
  role    = "roles/eventarc.viewer"
  member  = local.workload_sa_member
}

resource "google_pubsub_topic_iam_member" "hybrid_publisher" {
  for_each = local.create_workload_iam ? google_pubsub_topic.hybrid_bus : {}

  project = var.project_id
  topic   = each.value.name
  role    = "roles/pubsub.publisher"
  member  = local.workload_sa_member
}

data "google_project" "cmek_dlq" {
  count      = var.enable_cmek_service_agent_iam && var.project_number == null ? 1 : 0
  project_id = var.project_id
}

resource "google_kms_crypto_key_iam_member" "eventarc_cmek_service_agent" {
  for_each = var.enable_cmek_service_agent_iam ? local.eventarc_cmek_key_names : toset([])

  crypto_key_id = each.value
  role          = "roles/cloudkms.cryptoKeyEncrypterDecrypter"
  member        = local.eventarc_service_agent
}

resource "google_kms_crypto_key_iam_member" "pubsub_cmek_service_agent" {
  for_each = var.enable_cmek_service_agent_iam ? local.pubsub_cmek_key_names : toset([])

  crypto_key_id = each.value
  role          = "roles/cloudkms.cryptoKeyEncrypterDecrypter"
  member        = local.pubsub_service_agent
}

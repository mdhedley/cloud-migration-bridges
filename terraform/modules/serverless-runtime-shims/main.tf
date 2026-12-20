data "google_project" "current" {
  count      = var.deployment_topology == "cloud_run_internal" && var.project_number == null ? 1 : 0
  project_id = var.project_id
}

module "shared" {
  source = "../_shared"

  project_id                      = var.project_id
  project_number                  = var.project_number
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

  bridge_slug                 = "serverless-runtime-shims"
  source_cloud                = var.source_runtime == "azure-functions" ? "azure" : "aws"
  listen_port                 = var.listen_port
  cloud_run_max_concurrency   = local.effective_max_concurrency
  sidecar_cpu_idle            = var.sidecar_cpu_idle
  sidecar_startup_cpu_boost   = var.sidecar_startup_cpu_boost
  enable_immutable_audit_sink = var.enable_immutable_audit_sink
  allow_destructive_dev       = var.allow_destructive_dev
  audit_log_raw_keys          = var.audit_log_raw_keys
  audit_read_sample_rate      = var.audit_read_sample_rate
  audit_config_services       = local.audit_services
  oidc_audiences              = var.oidc_audiences
  direct_path_enabled         = var.direct_path_enabled
  enable_pubsub_seek_role     = false

  app_endpoint_env_vars = {
    SERVERLESS_SHIM_ENDPOINT = "__BRIDGE_ENDPOINT__"
  }
  extra_app_env_vars = {
    AWS_LAMBDA_RUNTIME_API = var.lambda_runtime_listen_addr
  }
  extra_env_vars   = local.extra_env_vars
  gcp_resource_ids = local.provisioned_resource_ids
  stage2_extra_config = {
    source_runtime             = var.source_runtime
    max_concurrency            = local.effective_max_concurrency
    timeout_seconds            = var.timeout_seconds
    http_format                = var.http_format
    pubsub_target              = var.pubsub_target
    lambda_runtime_listen_addr = var.lambda_runtime_listen_addr
    triggers_count             = length(var.triggers)
  }
}

# =============================================================================
# Eventarc Triggers (GCS, Firestore, Custom CloudEvents)
# =============================================================================

resource "google_eventarc_trigger" "eventarc" {
  for_each = local.eventarc_triggers

  project         = var.project_id
  location        = var.region
  name            = each.value.trigger_name
  service_account = var.workload_sa_email
  labels          = module.shared.effective_labels

  matching_criteria {
    attribute = "type"
    value     = each.value.ce_type
  }

  dynamic "matching_criteria" {
    for_each = each.value.type == "gcs_finalized" ? [1] : []
    content {
      attribute = "bucket"
      value     = each.value.bucket
    }
  }

  dynamic "matching_criteria" {
    for_each = each.value.type == "firestore_written" ? [1] : []
    content {
      attribute = "database"
      value     = each.value.database
    }
  }

  destination {
    dynamic "cloud_run_service" {
      for_each = var.deployment_topology == "cloud_run_internal" ? [1] : []
      content {
        service = local.cloud_run_service_name
        region  = var.region
        path    = each.value.target_path
      }
    }

    dynamic "http_endpoint" {
      for_each = var.deployment_topology != "cloud_run_internal" ? [1] : []
      content {
        uri = each.value.target_uri
      }
    }
  }
}

# =============================================================================
# Pub/Sub Push Subscriptions (Enforces ack_deadline_seconds >= timeout + 10)
# =============================================================================

resource "google_pubsub_subscription" "push" {
  for_each = local.pubsub_push_triggers

  project              = var.project_id
  name                 = each.value.sub_name
  topic                = each.value.topic_id
  ack_deadline_seconds = each.value.ack_deadline_seconds
  labels               = module.shared.effective_labels

  push_config {
    push_endpoint = each.value.push_endpoint

    dynamic "oidc_token" {
      for_each = local.create_workload_iam ? [1] : []
      content {
        service_account_email = var.workload_sa_email
      }
    }
  }

  dynamic "dead_letter_policy" {
    for_each = each.value.dead_letter_topic != null ? [1] : []
    content {
      dead_letter_topic     = each.value.dead_letter_topic
      max_delivery_attempts = each.value.max_delivery_attempts
    }
  }

  expiration_policy {
    ttl = ""
  }
}

# =============================================================================
# Cloud Scheduler HTTP OIDC Jobs
# =============================================================================

resource "google_cloud_scheduler_job" "cron" {
  for_each = local.schedule_triggers

  project   = var.project_id
  region    = var.region
  name      = each.value.job_name
  schedule  = each.value.cron
  time_zone = each.value.time_zone

  http_target {
    http_method = "POST"
    uri         = each.value.target_url

    dynamic "oidc_token" {
      for_each = local.create_workload_iam ? [1] : []
      content {
        service_account_email = var.workload_sa_email
      }
    }
  }
}

# =============================================================================
# Least-Privilege OIDC Invoker & Eventarc IAM Bindings
# =============================================================================

resource "google_cloud_run_v2_service_iam_member" "oidc_invoker" {
  count = var.deployment_topology == "cloud_run_internal" && local.create_workload_iam && length(var.triggers) > 0 ? 1 : 0

  project  = var.project_id
  location = var.region
  name     = local.cloud_run_service_name
  role     = "roles/run.invoker"
  member   = local.workload_sa_member

  depends_on = [module.shared]
}

resource "google_project_iam_member" "eventarc_receiver" {
  count = local.create_workload_iam && length(local.eventarc_triggers) > 0 ? 1 : 0

  project = var.project_id
  role    = "roles/eventarc.eventReceiver"
  member  = local.workload_sa_member
}

# =============================================================================
# Opt-In Pub/Sub DLQ Service Agent IAM
# =============================================================================

data "google_project" "cmek_dlq" {
  count      = var.enable_dlq_service_agent_iam && var.project_number == null ? 1 : 0
  project_id = var.project_id
}

resource "google_pubsub_topic_iam_member" "dlq_service_agent_publisher" {
  for_each = var.enable_dlq_service_agent_iam ? local.dlq_topic_ids : toset([])

  project = var.project_id
  topic   = each.value
  role    = "roles/pubsub.publisher"
  member  = local.pubsub_service_agent
}

resource "google_pubsub_subscription_iam_member" "dlq_service_agent_subscriber" {
  for_each = var.enable_dlq_service_agent_iam ? local.dlq_push_triggers : {}

  project      = var.project_id
  subscription = google_pubsub_subscription.push[each.key].name
  role         = "roles/pubsub.subscriber"
  member       = local.pubsub_service_agent
}

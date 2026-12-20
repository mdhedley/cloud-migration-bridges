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

  bridge_slug                         = "aws-sqs-sns"
  source_cloud                        = "aws"
  listen_port                         = var.listen_port
  enable_immutable_audit_sink         = var.enable_immutable_audit_sink
  allow_destructive_dev               = var.allow_destructive_dev
  audit_log_raw_keys                  = var.audit_log_raw_keys
  audit_read_sample_rate              = var.audit_read_sample_rate
  audit_config_services               = local.audit_services
  oidc_audiences                      = var.oidc_audiences
  direct_path_enabled                 = var.direct_path_enabled
  enable_pubsub_seek_role             = true
  pubsub_seek_role_id                 = var.pubsub_seek_role_id
  pubsub_seek_subscription_ids        = local.sqs_sub_names
  enable_pubsub_seek_subscription_iam = var.enable_pubsub_seek_subscription_iam

  app_env_var_keys = ["AWS_ENDPOINT_URL_SQS", "AWS_ENDPOINT_URL_SNS", "AWS_ENDPOINT_URL_STS"]
  extra_env_vars   = local.extra_env_vars
  gcp_resource_ids = local.provisioned_resource_ids
  stage2_extra_config = {
    enable_delayed_delivery = var.enable_delayed_delivery
    enable_firestore_state  = var.enable_firestore_state
    firestore_database_id   = var.firestore_database_id
    queues_json             = jsonencode(var.queues)
    sns_topics_json         = jsonencode(var.sns_topics)
  }
}

# =============================================================================
# Cloud Pub/Sub Resources for SQS Queues
# =============================================================================

resource "google_pubsub_topic" "sqs_queue" {
  for_each = local.sqs_queues_by_name

  project      = var.project_id
  name         = each.value.pubsub_name
  kms_key_name = var.cmek_kms_key_id
  labels       = module.shared.effective_labels

  depends_on = [google_kms_crypto_key_iam_member.pubsub_cmek_service_agent]
}

resource "google_pubsub_subscription" "sqs_queue" {
  for_each = local.sqs_queues_by_name

  project                    = var.project_id
  name                       = each.value.pubsub_name
  topic                      = google_pubsub_topic.sqs_queue[each.key].id
  ack_deadline_seconds       = each.value.ack_deadline
  enable_message_ordering    = each.value.is_fifo
  message_retention_duration = "${each.value.message_retention_seconds}s"
  labels                     = module.shared.effective_labels

  dynamic "dead_letter_policy" {
    for_each = each.value.has_native_dlq ? [1] : []
    content {
      dead_letter_topic     = "projects/${var.project_id}/topics/sqs-${replace(each.value.dead_letter_target, ".", "-")}"
      max_delivery_attempts = each.value.max_receive_count
    }
  }

  expiration_policy {
    ttl = ""
  }
}

# =============================================================================
# Cloud Pub/Sub Resources for SNS Topics & Subscriptions
# =============================================================================

resource "google_pubsub_topic" "sns_topic" {
  for_each = local.sns_topics_by_name

  project      = var.project_id
  name         = each.value.pubsub_name
  kms_key_name = var.cmek_kms_key_id
  labels       = module.shared.effective_labels

  depends_on = [google_kms_crypto_key_iam_member.pubsub_cmek_service_agent]
}

resource "google_pubsub_subscription" "sns_sub" {
  for_each = local.sns_subscriptions

  project                 = var.project_id
  name                    = each.value.pubsub_sub_id
  topic                   = google_pubsub_topic.sns_topic[each.value.topic_name].id
  filter                  = each.value.pubsub_filter
  enable_message_ordering = each.value.is_fifo
  labels                  = module.shared.effective_labels

  expiration_policy {
    ttl = ""
  }
}

# =============================================================================
# Optional Cloud Tasks Queue for SQS DelaySeconds > 0
# =============================================================================

resource "google_cloud_tasks_queue" "sqs_delay" {
  count = var.enable_delayed_delivery ? 1 : 0

  project  = var.project_id
  location = var.region
  name     = local.delay_queue_name
}

# =============================================================================
# Least-Privilege IAM Bindings for workload_sa_email
# =============================================================================

resource "google_pubsub_topic_iam_member" "sqs_publisher" {
  for_each = local.create_workload_iam ? google_pubsub_topic.sqs_queue : {}

  project = var.project_id
  topic   = each.value.name
  role    = "roles/pubsub.publisher"
  member  = local.workload_sa_member
}

resource "google_pubsub_subscription_iam_member" "sqs_subscriber" {
  for_each = local.create_workload_iam ? google_pubsub_subscription.sqs_queue : {}

  project      = var.project_id
  subscription = each.value.name
  role         = "roles/pubsub.subscriber"
  member       = local.workload_sa_member
}

resource "google_pubsub_topic_iam_member" "sns_publisher" {
  for_each = local.create_workload_iam ? google_pubsub_topic.sns_topic : {}

  project = var.project_id
  topic   = each.value.name
  role    = "roles/pubsub.publisher"
  member  = local.workload_sa_member
}

resource "google_cloud_tasks_queue_iam_member" "delay_enqueuer" {
  count = local.create_workload_iam && var.enable_delayed_delivery ? 1 : 0

  project  = var.project_id
  location = var.region
  name     = google_cloud_tasks_queue.sqs_delay[0].name
  role     = "roles/cloudtasks.enqueuer"
  member   = local.workload_sa_member
}

resource "google_project_iam_member" "firestore_state_user" {
  count = local.create_workload_iam && var.enable_firestore_state ? 1 : 0

  project = var.project_id
  role    = "roles/datastore.user"
  member  = local.workload_sa_member

  condition {
    title       = "scoped-firestore-db"
    description = "Scope Firestore access to target database only"
    expression  = "resource.name == \"projects/${var.project_id}/databases/${var.firestore_database_id}\" || resource.name.startsWith(\"projects/${var.project_id}/databases/${var.firestore_database_id}/\")"
  }
}

data "google_project" "cmek_dlq" {
  count      = (var.enable_cmek_service_agent_iam || var.enable_dlq_service_agent_iam) && var.project_number == null ? 1 : 0
  project_id = var.project_id
}

resource "google_kms_crypto_key_iam_member" "pubsub_cmek_service_agent" {
  for_each = var.enable_cmek_service_agent_iam ? local.pubsub_cmek_key_names : toset([])

  crypto_key_id = each.value
  role          = "roles/cloudkms.cryptoKeyEncrypterDecrypter"
  member        = local.pubsub_service_agent
}

resource "google_pubsub_topic_iam_member" "dlq_service_agent_publisher" {
  for_each = var.enable_dlq_service_agent_iam ? local.dlq_topic_names : toset([])

  project = var.project_id
  topic   = each.value
  role    = "roles/pubsub.publisher"
  member  = local.pubsub_service_agent
}

resource "google_pubsub_subscription_iam_member" "dlq_service_agent_subscriber" {
  for_each = var.enable_dlq_service_agent_iam ? local.dlq_sqs_queues : {}

  project      = var.project_id
  subscription = google_pubsub_subscription.sqs_queue[each.key].name
  role         = "roles/pubsub.subscriber"
  member       = local.pubsub_service_agent
}

resource "google_pubsub_topic" "sb_queue_topic" {
  for_each = local.queue_specs

  project                    = var.project_id
  name                       = "sb-${each.value.sanitized}"
  message_retention_duration = each.value.ttl_duration
  kms_key_name               = var.cmek_kms_key_id
  labels                     = var.labels

  depends_on = [google_kms_crypto_key_iam_member.pubsub_cmek_service_agent]
}

resource "google_pubsub_topic" "sb_queue_dlq" {
  for_each = { for k, v in local.queue_specs : k => v if v.enable_dlq }

  project      = var.project_id
  name         = "sb-${each.value.sanitized}-dlq"
  kms_key_name = var.cmek_kms_key_id
  labels       = var.labels

  depends_on = [google_kms_crypto_key_iam_member.pubsub_cmek_service_agent]
}

resource "google_pubsub_subscription" "sb_queue_sub" {
  for_each = local.queue_specs

  project                 = var.project_id
  name                    = "sb-${each.value.sanitized}-sub"
  topic                   = google_pubsub_topic.sb_queue_topic[each.key].id
  ack_deadline_seconds    = each.value.ack_deadline
  enable_message_ordering = each.value.requires_session
  labels                  = var.labels

  dynamic "dead_letter_policy" {
    for_each = each.value.native_dlq_enabled ? [1] : []
    content {
      dead_letter_topic     = google_pubsub_topic.sb_queue_dlq[each.key].id
      max_delivery_attempts = each.value.max_delivery_count
    }
  }

  expiration_policy {
    ttl = ""
  }
}

resource "google_pubsub_topic" "sb_topic" {
  for_each = local.topic_specs

  project                    = var.project_id
  name                       = "sb-${each.value.sanitized}"
  message_retention_duration = each.value.ttl_duration
  kms_key_name               = var.cmek_kms_key_id
  labels                     = var.labels

  depends_on = [google_kms_crypto_key_iam_member.pubsub_cmek_service_agent]
}

resource "google_pubsub_topic" "sb_topic_sub_dlq" {
  for_each = { for k, v in local.subscription_specs : k => v if v.enable_dlq }

  project      = var.project_id
  name         = "sb-${each.value.topic_sanitized}-sub-${each.value.sub_sanitized}-dlq"
  kms_key_name = var.cmek_kms_key_id
  labels       = var.labels

  depends_on = [google_kms_crypto_key_iam_member.pubsub_cmek_service_agent]
}

resource "google_pubsub_subscription" "sb_topic_sub" {
  for_each = local.subscription_specs

  project                 = var.project_id
  name                    = "sb-${each.value.topic_sanitized}-sub-${each.value.sub_sanitized}"
  topic                   = google_pubsub_topic.sb_topic[each.value.topic_name].id
  ack_deadline_seconds    = each.value.ack_deadline
  enable_message_ordering = each.value.requires_session
  filter                  = each.value.pubsub_filter
  labels                  = var.labels

  dynamic "dead_letter_policy" {
    for_each = each.value.native_dlq ? [1] : []
    content {
      dead_letter_topic     = google_pubsub_topic.sb_topic_sub_dlq[each.key].id
      max_delivery_attempts = each.value.max_delivery
    }
  }

  expiration_policy {
    ttl = ""
  }
}

resource "google_pubsub_topic" "az_storage_topic" {
  for_each = local.storage_queue_specs

  project                    = var.project_id
  name                       = "azq-${each.value.account_sanitized}-${each.value.queue_sanitized}"
  message_retention_duration = each.value.ttl_duration
  kms_key_name               = var.cmek_kms_key_id
  labels                     = var.labels

  depends_on = [google_kms_crypto_key_iam_member.pubsub_cmek_service_agent]
}

resource "google_pubsub_subscription" "az_storage_sub" {
  for_each = local.storage_queue_specs

  project              = var.project_id
  name                 = "azq-${each.value.account_sanitized}-${each.value.queue_sanitized}-sub"
  topic                = google_pubsub_topic.az_storage_topic[each.key].id
  ack_deadline_seconds = 30
  labels               = var.labels

  expiration_policy {
    ttl = ""
  }
}

resource "google_cloud_tasks_queue" "delayed_enqueue" {
  count = var.create_cloud_tasks_delay_queue ? 1 : 0

  project  = var.project_id
  name     = "${var.name_prefix}-servicebus-delayed"
  location = var.region
}

resource "google_pubsub_topic_iam_member" "sb_queue_publisher" {
  for_each = local.create_workload_iam ? google_pubsub_topic.sb_queue_topic : {}

  project = var.project_id
  topic   = each.value.name
  role    = "roles/pubsub.publisher"
  member  = local.workload_sa_member
}

resource "google_pubsub_topic_iam_member" "sb_queue_dlq_publisher" {
  for_each = local.create_workload_iam ? google_pubsub_topic.sb_queue_dlq : {}

  project = var.project_id
  topic   = each.value.name
  role    = "roles/pubsub.publisher"
  member  = local.workload_sa_member
}

resource "google_pubsub_topic_iam_member" "sb_topic_publisher" {
  for_each = local.create_workload_iam ? google_pubsub_topic.sb_topic : {}

  project = var.project_id
  topic   = each.value.name
  role    = "roles/pubsub.publisher"
  member  = local.workload_sa_member
}

resource "google_pubsub_topic_iam_member" "sb_topic_sub_dlq_publisher" {
  for_each = local.create_workload_iam ? google_pubsub_topic.sb_topic_sub_dlq : {}

  project = var.project_id
  topic   = each.value.name
  role    = "roles/pubsub.publisher"
  member  = local.workload_sa_member
}

resource "google_pubsub_topic_iam_member" "az_storage_publisher" {
  for_each = local.create_workload_iam ? google_pubsub_topic.az_storage_topic : {}

  project = var.project_id
  topic   = each.value.name
  role    = "roles/pubsub.publisher"
  member  = local.workload_sa_member
}

resource "google_pubsub_subscription_iam_member" "sb_queue_subscriber" {
  for_each = local.create_workload_iam ? google_pubsub_subscription.sb_queue_sub : {}

  project      = var.project_id
  subscription = each.value.name
  role         = "roles/pubsub.subscriber"
  member       = local.workload_sa_member
}

resource "google_pubsub_subscription_iam_member" "sb_queue_viewer" {
  for_each = local.create_workload_iam ? google_pubsub_subscription.sb_queue_sub : {}

  project      = var.project_id
  subscription = each.value.name
  role         = "roles/pubsub.viewer"
  member       = local.workload_sa_member
}

resource "google_pubsub_subscription_iam_member" "sb_topic_subscriber" {
  for_each = local.create_workload_iam ? google_pubsub_subscription.sb_topic_sub : {}

  project      = var.project_id
  subscription = each.value.name
  role         = "roles/pubsub.subscriber"
  member       = local.workload_sa_member
}

resource "google_pubsub_subscription_iam_member" "sb_topic_viewer" {
  for_each = local.create_workload_iam ? google_pubsub_subscription.sb_topic_sub : {}

  project      = var.project_id
  subscription = each.value.name
  role         = "roles/pubsub.viewer"
  member       = local.workload_sa_member
}

resource "google_pubsub_subscription_iam_member" "az_storage_subscriber" {
  for_each = local.create_workload_iam ? google_pubsub_subscription.az_storage_sub : {}

  project      = var.project_id
  subscription = each.value.name
  role         = "roles/pubsub.subscriber"
  member       = local.workload_sa_member
}

resource "google_pubsub_subscription_iam_member" "az_storage_viewer" {
  for_each = local.create_workload_iam ? google_pubsub_subscription.az_storage_sub : {}

  project      = var.project_id
  subscription = each.value.name
  role         = "roles/pubsub.viewer"
  member       = local.workload_sa_member
}

resource "google_cloud_tasks_queue_iam_member" "workload_cloudtasks_enqueuer" {
  count = local.create_workload_iam && var.create_cloud_tasks_delay_queue ? 1 : 0

  project  = var.project_id
  location = var.region
  name     = google_cloud_tasks_queue.delayed_enqueue[0].name
  role     = "roles/cloudtasks.enqueuer"
  member   = local.workload_sa_member
}

resource "google_cloud_tasks_queue_iam_member" "workload_cloudtasks_task_deleter" {
  count = local.create_workload_iam && var.create_cloud_tasks_delay_queue ? 1 : 0

  project  = var.project_id
  location = var.region
  name     = google_cloud_tasks_queue.delayed_enqueue[0].name
  role     = "roles/cloudtasks.taskDeleter"
  member   = local.workload_sa_member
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

  bridge_slug                  = "azure-servicebus-queues"
  source_cloud                 = "azure"
  bridge_image_registry        = var.bridge_image_registry
  amqp_tcp_port                = 5672
  enable_pubsub_seek_role      = true
  pubsub_seek_role_id          = var.pubsub_seek_role_id
  pubsub_seek_subscription_ids = local.all_subscription_ids
  audit_log_raw_keys           = var.audit_log_raw_keys
  audit_read_sample_rate       = var.audit_read_sample_rate

  app_env_var_keys = [
    "AZURE_SERVICEBUS_ENDPOINT",
    "AZURE_SERVICEBUS_FULLY_QUALIFIED_NAMESPACE",
    "AZURE_STORAGE_QUEUE_ENDPOINT",
  ]

  app_endpoint_env_vars = {
    SERVICEBUS_CONNECTION_STRING       = "Endpoint=__BRIDGE_ENDPOINT__/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=bridge-managed"
    AZURE_SERVICEBUS_CONNECTION_STRING = "Endpoint=__BRIDGE_ENDPOINT__/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=bridge-managed"
  }

  extra_env_vars = merge(
    {
      PUBSUB_PROJECT_ID = var.project_id
    },
    var.create_cloud_tasks_delay_queue ? {
      CLOUD_TASKS_QUEUE_PATH = local.cloud_tasks_queue_path
    } : {},
  )

  gcp_resource_ids = local.bridge_resource_ids

  stage2_extra_config = {
    amqp_tcp_port                  = "5672"
    create_cloud_tasks_delay_queue = tostring(var.create_cloud_tasks_delay_queue)
    servicebus_queues              = join(",", [for q in var.servicebus_queues : q.name])
    servicebus_topics              = join(",", [for t in var.servicebus_topics : t.name])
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

resource "google_pubsub_topic_iam_member" "dlq_queue_service_agent_publisher" {
  for_each = var.enable_dlq_service_agent_iam ? local.native_dlq_queues : {}

  project = var.project_id
  topic   = google_pubsub_topic.sb_queue_dlq[each.key].name
  role    = "roles/pubsub.publisher"
  member  = local.pubsub_service_agent
}

resource "google_pubsub_subscription_iam_member" "dlq_queue_service_agent_subscriber" {
  for_each = var.enable_dlq_service_agent_iam ? local.native_dlq_queues : {}

  project      = var.project_id
  subscription = google_pubsub_subscription.sb_queue_sub[each.key].name
  role         = "roles/pubsub.subscriber"
  member       = local.pubsub_service_agent
}

resource "google_pubsub_topic_iam_member" "dlq_sub_service_agent_publisher" {
  for_each = var.enable_dlq_service_agent_iam ? local.native_dlq_topic_subs : {}

  project = var.project_id
  topic   = google_pubsub_topic.sb_topic_sub_dlq[each.key].name
  role    = "roles/pubsub.publisher"
  member  = local.pubsub_service_agent
}

resource "google_pubsub_subscription_iam_member" "dlq_sub_service_agent_subscriber" {
  for_each = var.enable_dlq_service_agent_iam ? local.native_dlq_topic_subs : {}

  project      = var.project_id
  subscription = google_pubsub_subscription.sb_topic_sub[each.key].name
  role         = "roles/pubsub.subscriber"
  member       = local.pubsub_service_agent
}

resource "google_pubsub_topic" "hub" {
  for_each = local.hubs_by_name

  project                    = var.project_id
  name                       = each.value.pubsub_topic_name
  message_retention_duration = each.value.retention_duration
  kms_key_name               = var.cmek_kms_key_id

  labels = merge(var.labels, {
    "managed-by"  = "cloud-migration-bridges"
    "bridge-slug" = "azure-eventhubs"
  })

  depends_on = [google_kms_crypto_key_iam_member.pubsub_cmek_service_agent]
}

resource "google_pubsub_subscription" "partition" {
  for_each = local.partition_subscriptions

  project                    = var.project_id
  name                       = each.value.pubsub_sub_name
  topic                      = google_pubsub_topic.hub[each.value.hub_name].id
  filter                     = each.value.pubsub_filter
  enable_message_ordering    = true
  retain_acked_messages      = true
  message_retention_duration = each.value.retention_duration
  ack_deadline_seconds       = each.value.ack_deadline_seconds

  labels = merge(var.labels, {
    "managed-by"  = "cloud-migration-bridges"
    "bridge-slug" = "azure-eventhubs"
  })

  expiration_policy {
    ttl = ""
  }
}

resource "google_pubsub_subscription" "capture_gcs" {
  for_each = var.enable_capture_gcs ? local.hubs_by_name : {}

  project                    = var.project_id
  name                       = "${each.value.pubsub_topic_name}-capture-gcs"
  topic                      = google_pubsub_topic.hub[each.key].id
  message_retention_duration = each.value.retention_duration
  retain_acked_messages      = false

  cloud_storage_config {
    bucket          = var.capture_gcs_bucket
    filename_prefix = "${each.value.sanitized_name}/"
  }

  labels = merge(var.labels, {
    "managed-by"  = "cloud-migration-bridges"
    "bridge-slug" = "azure-eventhubs"
  })

  expiration_policy {
    ttl = ""
  }
}

resource "google_pubsub_subscription" "capture_bigquery" {
  for_each = var.enable_capture_bigquery ? local.hubs_by_name : {}

  project                    = var.project_id
  name                       = "${each.value.pubsub_topic_name}-capture-bq"
  topic                      = google_pubsub_topic.hub[each.key].id
  message_retention_duration = each.value.retention_duration
  retain_acked_messages      = false

  bigquery_config {
    table          = var.capture_bigquery_table
    write_metadata = true
  }

  labels = merge(var.labels, {
    "managed-by"  = "cloud-migration-bridges"
    "bridge-slug" = "azure-eventhubs"
  })

  expiration_policy {
    ttl = ""
  }
}

resource "google_pubsub_topic_iam_member" "hub_publisher" {
  for_each = local.create_workload_iam ? local.hubs_by_name : {}

  project = var.project_id
  topic   = google_pubsub_topic.hub[each.key].name
  role    = "roles/pubsub.publisher"
  member  = local.workload_sa_member
}

resource "google_pubsub_subscription_iam_member" "partition_subscriber" {
  for_each = local.create_workload_iam ? local.partition_subscriptions : {}

  project      = var.project_id
  subscription = google_pubsub_subscription.partition[each.key].name
  role         = "roles/pubsub.subscriber"
  member       = local.workload_sa_member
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
  manage_project_iam_audit_config = var.manage_project_iam_audit_config
  labels                          = var.labels

  bridge_slug                         = "azure-eventhubs"
  source_cloud                        = "azure"
  bridge_image_registry               = var.bridge_image_registry
  listen_port                         = var.listen_port
  amqp_tcp_port                       = 5673
  enable_http2                        = var.enable_http2
  enable_pubsub_seek_role             = true
  pubsub_seek_role_id                 = var.pubsub_seek_role_id
  pubsub_seek_subscription_ids        = local.all_subscription_ids
  enable_pubsub_seek_subscription_iam = var.enable_pubsub_seek_subscription_iam
  allow_destructive_dev               = var.allow_destructive_dev
  audit_log_raw_keys                  = var.audit_log_raw_keys
  audit_read_sample_rate              = var.audit_read_sample_rate
  enable_immutable_audit_sink         = var.enable_immutable_audit_sink
  audit_config_services               = local.audit_services
  oidc_audiences                      = var.oidc_audiences
  direct_path_enabled                 = var.direct_path_enabled
  vpc_subnetwork_id                   = var.vpc_subnetwork_id
  extra_env_vars                      = local.extra_env_vars
  app_env_var_keys                    = ["AZURE_EVENTHUBS_ENDPOINT"]
  app_endpoint_env_vars = {
    EVENTHUB_FULLY_QUALIFIED_NAMESPACE = "__BRIDGE_ENDPOINT__"
  }
  gcp_resource_ids = local.provisioned_resource_ids
  stage2_extra_config = {
    default_partition_count = tostring(var.default_partition_count)
    max_batch_bytes         = tostring(var.max_batch_bytes)
    amqp_tcp_port           = "5673"
    event_hubs              = jsonencode([for h in var.event_hubs : h.name])
  }
}

data "google_project" "cmek_dlq" {
  count      = var.enable_cmek_service_agent_iam && var.project_number == null ? 1 : 0
  project_id = var.project_id
}

resource "google_kms_crypto_key_iam_member" "pubsub_cmek_service_agent" {
  for_each = var.enable_cmek_service_agent_iam ? local.pubsub_cmek_key_names : toset([])

  crypto_key_id = each.value
  role          = "roles/cloudkms.cryptoKeyEncrypterDecrypter"
  member        = local.pubsub_service_agent
}

resource "google_storage_bucket" "s3_bucket" {
  for_each = local.bucket_specs

  project                     = var.project_id
  name                        = each.value.bucket_name
  location                    = each.value.location
  storage_class               = each.value.storage_class
  uniform_bucket_level_access = var.ubla_enabled
  public_access_prevention    = "enforced"
  enable_object_retention     = each.value.object_lock_enabled
  labels                      = module.shared.effective_labels

  versioning {
    enabled = each.value.versioning_enabled
  }

  # Irreversible bucket-wide retention lock is strictly opt-in and isolated from
  # _bridge_staging/ multipart cleanup; standard object_lock_enabled uses per-object retention.
  dynamic "retention_policy" {
    for_each = each.value.lock_bucket_retention_policy ? [each.value] : []
    content {
      retention_period = retention_policy.value.default_retention_days * 86400
      is_locked        = true
    }
  }

  dynamic "encryption" {
    for_each = each.value.kms_key_name != null ? [each.value.kms_key_name] : []
    content {
      default_kms_key_name = encryption.value
    }
  }

  dynamic "lifecycle_rule" {
    for_each = var.enable_staging_lifecycle_rule ? [each.value] : []
    content {
      action {
        type = "Delete"
      }
      condition {
        age            = lifecycle_rule.value.abort_incomplete_multipart_days
        matches_prefix = [var.staging_prefix]
      }
    }
  }

  depends_on = [google_kms_crypto_key_iam_member.gcs_cmek_service_agent]
}

# Resource-level least-privilege IAM bindings (never project-level storage roles).
resource "google_storage_bucket_iam_member" "workload_object_user" {
  for_each = local.create_workload_iam ? local.bucket_specs : {}

  bucket = google_storage_bucket.s3_bucket[each.key].name
  role   = "roles/storage.objectAdmin"
  member = local.workload_sa_member
}

resource "google_storage_bucket_iam_member" "workload_bucket_reader" {
  for_each = local.create_workload_iam ? local.bucket_specs : {}

  bucket = google_storage_bucket.s3_bucket[each.key].name
  role   = "roles/storage.bucketViewer"
  member = local.workload_sa_member
}

resource "google_kms_crypto_key_iam_member" "workload_cmek" {
  for_each = local.create_workload_iam ? local.kms_key_names : toset([])

  crypto_key_id = each.value
  role          = "roles/cloudkms.cryptoKeyEncrypterDecrypter"
  member        = local.workload_sa_member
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

  bridge_slug            = "aws-s3-advanced"
  source_cloud           = "aws"
  bridge_image_registry  = var.bridge_image_registry
  audit_log_raw_keys     = var.audit_log_raw_keys
  audit_read_sample_rate = var.audit_read_sample_rate

  app_env_var_keys = var.enable_sts_broker ? [
    "AWS_ENDPOINT_URL_S3",
    "AWS_ENDPOINT_URL_STS",
    ] : [
    "AWS_ENDPOINT_URL_S3",
  ]

  extra_env_vars = {
    GCS_PROJECT_ID        = var.project_id
    ENABLE_STS_BROKER     = tostring(var.enable_sts_broker)
    S3_MPU_STAGING_PREFIX = var.staging_prefix
    S3_UBLA_ENABLED       = tostring(var.ubla_enabled)
  }

  gcp_resource_ids = local.bridge_resource_ids

  stage2_extra_config = {
    enable_sts_broker = tostring(var.enable_sts_broker)
    staging_prefix    = var.staging_prefix
    buckets           = join(",", [for b in var.buckets : b.name])
    bucket_names      = join(",", [for k, b in google_storage_bucket.s3_bucket : b.name])
  }
}

data "google_project" "cmek_dlq" {
  count      = var.enable_cmek_service_agent_iam && var.project_number == null ? 1 : 0
  project_id = var.project_id
}

resource "google_kms_crypto_key_iam_member" "gcs_cmek_service_agent" {
  for_each = var.enable_cmek_service_agent_iam ? local.kms_key_names : toset([])

  crypto_key_id = each.value
  role          = "roles/cloudkms.cryptoKeyEncrypterDecrypter"
  member        = local.gcs_service_agent
}

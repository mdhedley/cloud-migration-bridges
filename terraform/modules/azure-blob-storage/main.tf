resource "google_storage_bucket" "container" {
  for_each = local.container_specs

  project                     = var.project_id
  name                        = each.value.bucket_name
  location                    = each.value.location
  storage_class               = each.value.storage_class
  uniform_bucket_level_access = each.value.uniform_bucket_level_access
  public_access_prevention    = "enforced"
  labels                      = module.shared.effective_labels

  versioning {
    enabled = each.value.versioning_enabled
  }

  soft_delete_policy {
    retention_duration_seconds = each.value.soft_delete_retention_days * 86400
  }

  dynamic "encryption" {
    for_each = each.value.kms_key_name != null ? [each.value.kms_key_name] : []
    content {
      default_kms_key_name = encryption.value
    }
  }

  dynamic "lifecycle_rule" {
    for_each = var.enable_staging_lifecycle_rule ? [1] : []
    content {
      action {
        type = "Delete"
      }
      condition {
        age            = each.value.staging_cleanup_days
        matches_prefix = [var.staging_prefix]
      }
    }
  }

  depends_on = [google_kms_crypto_key_iam_member.gcs_cmek_service_agent]
}

# Resource-level least-privilege IAM bindings (never project-level storage roles).
resource "google_storage_bucket_iam_member" "workload_object_user" {
  for_each = local.create_workload_iam ? local.container_specs : {}

  bucket = google_storage_bucket.container[each.key].name
  role   = "roles/storage.objectAdmin"
  member = local.workload_sa_member
}

resource "google_storage_bucket_iam_member" "workload_bucket_reader" {
  for_each = local.create_workload_iam ? local.container_specs : {}

  bucket = google_storage_bucket.container[each.key].name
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

  bridge_slug            = "azure-blob-storage"
  source_cloud           = "azure"
  bridge_image_registry  = var.bridge_image_registry
  audit_log_raw_keys     = var.audit_log_raw_keys
  audit_read_sample_rate = var.audit_read_sample_rate

  app_env_var_keys = [
    "AZURE_STORAGE_BLOB_ENDPOINT",
  ]

  app_endpoint_env_vars = {
    AZURE_STORAGE_CONNECTION_STRING = "DefaultEndpointsProtocol=http;AccountName=${var.storage_account_name};AccountKey=bridge-managed;BlobEndpoint=__BRIDGE_ENDPOINT__/${var.storage_account_name}"
  }

  extra_env_vars = {
    GCS_PROJECT_ID            = var.project_id
    AZURE_STORAGE_ACCOUNT     = var.storage_account_name
    AZURE_BLOB_STAGING_PREFIX = var.staging_prefix
    ENABLE_PAGEBLOB_PROFILE   = tostring(var.enable_pageblob_profile)
  }

  gcp_resource_ids = local.bridge_resource_ids

  stage2_extra_config = {
    storage_account_name = var.storage_account_name
    staging_prefix       = var.staging_prefix
    containers           = join(",", [for c in var.containers : c.name])
    bucket_names         = join(",", [for k, b in google_storage_bucket.container : b.name])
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

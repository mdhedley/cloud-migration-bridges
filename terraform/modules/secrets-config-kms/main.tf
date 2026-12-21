resource "google_secret_manager_secret" "managed_secret" {
  for_each = local.secret_specs

  project   = var.project_id
  secret_id = each.value.secret_id
  labels    = each.value.labels

  replication {
    dynamic "auto" {
      for_each = length(each.value.replication_locations) == 0 ? [1] : []
      content {
        dynamic "customer_managed_encryption" {
          for_each = each.value.kms_key_name != null ? [each.value.kms_key_name] : []
          content {
            kms_key_name = customer_managed_encryption.value
          }
        }
      }
    }

    dynamic "user_managed" {
      for_each = length(each.value.replication_locations) > 0 ? [1] : []
      content {
        dynamic "replicas" {
          for_each = each.value.replication_locations
          content {
            location = replicas.value
            dynamic "customer_managed_encryption" {
              for_each = each.value.kms_key_name != null ? [each.value.kms_key_name] : []
              content {
                kms_key_name = customer_managed_encryption.value
              }
            }
          }
        }
      }
    }
  }

  depends_on = [google_kms_crypto_key_iam_member.secretmanager_cmek_service_agent]
}

resource "google_kms_key_ring" "bridge_ring" {
  count = length(local.kms_key_specs) > 0 ? 1 : 0

  project  = var.project_id
  name     = local.effective_key_ring_name
  location = var.region
}

resource "google_kms_crypto_key" "bridge_key" {
  for_each = local.kms_key_specs

  name            = each.value.name
  key_ring        = google_kms_key_ring.bridge_ring[0].id
  purpose         = each.value.purpose
  rotation_period = each.value.purpose == "ENCRYPT_DECRYPT" ? each.value.rotation_period : null
  labels          = var.labels

  version_template {
    algorithm        = each.value.algorithm
    protection_level = each.value.protection_level
  }
}

# Resource-level least-privilege IAM bindings (never project-level secretmanager/cloudkms roles).
resource "google_secret_manager_secret_iam_member" "workload_secret_accessor" {
  for_each = local.create_workload_iam ? local.secret_specs : {}

  project   = var.project_id
  secret_id = google_secret_manager_secret.managed_secret[each.key].secret_id
  role      = "roles/secretmanager.secretAccessor"
  member    = local.workload_sa_member
}

resource "google_secret_manager_secret_iam_member" "workload_secret_version_manager" {
  for_each = local.create_workload_iam ? local.secret_specs : {}

  project   = var.project_id
  secret_id = google_secret_manager_secret.managed_secret[each.key].secret_id
  role      = "roles/secretmanager.secretVersionManager"
  member    = local.workload_sa_member
}

resource "google_kms_crypto_key_iam_member" "workload_kms_crypto" {
  for_each = local.create_workload_iam ? local.kms_key_specs : {}

  crypto_key_id = google_kms_crypto_key.bridge_key[each.key].id
  role = (
    each.value.purpose == "ASYMMETRIC_SIGN"
    ? "roles/cloudkms.signerVerifier"
    : "roles/cloudkms.cryptoKeyEncrypterDecrypter"
  )
  member = local.workload_sa_member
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

  bridge_slug            = "secrets-config-kms"
  source_cloud           = "multi-cloud"
  bridge_image_registry  = var.bridge_image_registry
  audit_log_raw_keys     = var.audit_log_raw_keys
  audit_read_sample_rate = var.audit_read_sample_rate

  app_env_var_keys = compact([
    "AWS_ENDPOINT_URL_SECRETS_MANAGER",
    "AWS_ENDPOINT_URL_SSM",
    "AWS_ENDPOINT_URL_KMS",
    var.enable_sts_broker ? "AWS_ENDPOINT_URL_STS" : "",
    "AZURE_KEYVAULT_URL",
    "AZURE_APPCONFIG_ENDPOINT",
  ])

  extra_env_vars = {
    GCP_PROJECT_ID           = var.project_id
    GCP_REGION               = var.region
    ENABLE_STS_BROKER        = tostring(var.enable_sts_broker)
    SECRET_CACHE_TTL_SECONDS = tostring(var.cache_ttl_seconds)
  }

  gcp_resource_ids = local.bridge_resource_ids

  stage2_extra_config = {
    enable_sts_broker = tostring(var.enable_sts_broker)
    cache_ttl_seconds = tostring(var.cache_ttl_seconds)
    kms_key_ring_name = length(local.kms_key_specs) > 0 ? local.effective_key_ring_name : ""
    secret_ids        = join(",", [for _, s in google_secret_manager_secret.managed_secret : s.secret_id])
    kms_keys          = join(",", [for k in var.kms_keys : k.name])
  }
}

data "google_project" "cmek_dlq" {
  count      = var.enable_cmek_service_agent_iam && var.project_number == null ? 1 : 0
  project_id = var.project_id
}

resource "google_kms_crypto_key_iam_member" "secretmanager_cmek_service_agent" {
  for_each = var.enable_cmek_service_agent_iam ? local.secret_cmek_key_names : toset([])

  crypto_key_id = each.value
  role          = "roles/cloudkms.cryptoKeyEncrypterDecrypter"
  member        = local.sm_service_agent
}

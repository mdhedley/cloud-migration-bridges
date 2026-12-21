resource "google_identity_platform_config" "default" {
  count = var.manage_identity_platform_config ? 1 : 0

  project            = var.project_id
  authorized_domains = var.authorized_domains

  multi_tenant {
    allow_tenants = var.allow_tenants
  }

  sign_in {
    email {
      enabled           = true
      password_required = true
    }
  }

  dynamic "blocking_functions" {
    for_each = length(local.blocking_triggers) > 0 ? [1] : []
    content {
      dynamic "triggers" {
        for_each = local.blocking_triggers
        content {
          event_type   = triggers.key
          function_uri = triggers.value
        }
      }
    }
  }
}

resource "google_identity_platform_tenant" "tenant" {
  for_each = var.tenants

  project                  = var.project_id
  display_name             = each.value.display_name
  allow_password_signup    = each.value.allow_password_signup
  enable_email_link_signin = each.value.enable_email_link_signin
  disable_auth             = each.value.disable_auth
  deletion_policy          = var.auto_provision_dev ? "DELETE" : "ABANDON"
}

resource "google_identity_platform_oauth_idp_config" "oidc" {
  for_each = var.oidc_idp_configs

  project       = var.project_id
  name          = startswith(each.key, "oidc.") ? each.key : "oidc.${each.key}"
  display_name  = coalesce(each.value.display_name, each.key)
  enabled       = each.value.enabled
  client_id     = each.value.client_id
  issuer        = each.value.issuer
  client_secret = lookup(var.oidc_idp_client_secrets, each.key, null)

  response_type {
    id_token = each.value.response_type_id_token
    code     = each.value.response_type_code
  }
}

resource "google_identity_platform_inbound_saml_config" "saml" {
  for_each = var.saml_idp_configs

  project      = var.project_id
  name         = startswith(each.key, "saml.") ? each.key : "saml.${each.key}"
  display_name = coalesce(each.value.display_name, each.key)
  enabled      = each.value.enabled

  idp_config {
    idp_entity_id = each.value.idp_entity_id
    sso_url       = each.value.sso_url
    dynamic "idp_certificates" {
      for_each = each.value.idp_certificates
      content {
        x509_certificate = idp_certificates.value
      }
    }
  }

  sp_config {
    sp_entity_id = each.value.sp_entity_id
    callback_uri = each.value.callback_uri
  }
}

# Least-privilege Identity Platform & conditional Firestore claims-overflow IAM bindings.
resource "google_project_iam_member" "identity_viewer" {
  for_each = local.iam_members

  project = var.project_id
  role    = "roles/identityplatform.viewer"
  member  = each.value
}

resource "google_project_iam_member" "identity_admin" {
  for_each = (var.enable_admin_mutations || var.auto_provision_dev) ? local.iam_members : toset([])

  project = var.project_id
  role    = "roles/identityplatform.admin"
  member  = each.value
}

resource "google_project_iam_member" "firestore_claims_overflow" {
  for_each = local.use_claims_overflow_store ? local.iam_members : toset([])

  project = var.project_id
  role    = "roles/datastore.user"
  member  = each.value

  condition {
    title       = "scoped-claims-overflow-firestore"
    description = "Scope claims_overflow Firestore access to target database only"
    expression  = "resource.name == \"projects/${var.project_id}/databases/${var.firestore_database_id}\" || resource.name.startsWith(\"projects/${var.project_id}/databases/${var.firestore_database_id}/\")"
  }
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

  bridge_slug                 = "identity-cognito-entra"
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
    "AWS_ENDPOINT_URL_COGNITO_IDENTITY_PROVIDER",
    var.enable_sts_broker ? "AWS_ENDPOINT_URL_STS" : "",
    var.enable_entra_oidc_adapter ? "ENTRA_AUTHORITY_ENDPOINT" : "",
  ])

  extra_env_vars   = local.extra_env_vars
  gcp_resource_ids = local.bridge_resource_ids

  stage2_extra_config = {
    default_port               = "8094"
    enable_sts_broker          = tostring(var.enable_sts_broker)
    enable_entra_oidc_adapter  = tostring(var.enable_entra_oidc_adapter)
    claims_overflow_store      = local.use_claims_overflow_store ? "firestore" : "memory"
    claims_overflow_collection = var.claims_overflow_collection
    claims_overflow_max_bytes  = tostring(var.claims_overflow_max_bytes)
    firestore_database_id      = var.firestore_database_id
  }
}

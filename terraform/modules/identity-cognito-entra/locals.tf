locals {
  workload_sa_member = (
    try(trimspace(var.workload_sa_email) != "", false)
    ? "serviceAccount:${trimspace(var.workload_sa_email)}"
    : null
  )

  workforce_principal_set = (
    var.workforce_identity_pool_id != null
    ? "principalSet://iam.googleapis.com/${trim(trimprefix(trimspace(var.workforce_identity_pool_id), "//iam.googleapis.com/"), "/")}/*"
    : null
  )

  iam_members = toset(compact([
    local.workload_sa_member,
    local.workforce_principal_set,
  ]))

  use_claims_overflow_store = (
    var.enable_claims_overflow_store ||
    var.backend_profile == "identity-platform-firestore-claims-overflow"
  )

  audit_services = (
    var.enable_data_access_audit_logs
    ? compact([
      "identitytoolkit.googleapis.com",
      "run.googleapis.com",
      local.use_claims_overflow_store ? "firestore.googleapis.com" : "",
    ])
    : []
  )

  blocking_triggers = merge(
    try(trimspace(var.blocking_before_sign_in_uri) != "", false) ? {
      beforeSignIn = trimspace(var.blocking_before_sign_in_uri)
    } : {},
    try(trimspace(var.blocking_before_create_uri) != "", false) ? {
      beforeCreate = trimspace(var.blocking_before_create_uri)
    } : {},
  )

  extra_env_vars = {
    GCP_PROJECT_ID             = var.project_id
    GCP_REGION                 = var.region
    ENABLE_STS_BROKER          = tostring(var.enable_sts_broker)
    ENABLE_ENTRA_OIDC_ADAPTER  = tostring(var.enable_entra_oidc_adapter)
    CLAIMS_OVERFLOW_MAX_BYTES  = tostring(var.claims_overflow_max_bytes)
    CLAIMS_OVERFLOW_STORE      = local.use_claims_overflow_store ? "firestore" : "memory"
    CLAIMS_OVERFLOW_COLLECTION = var.claims_overflow_collection
    FIRESTORE_DATABASE_ID      = var.firestore_database_id
  }

  tenant_ids = {
    for k, t in google_identity_platform_tenant.tenant : k => t.id
  }

  oidc_idp_config_ids = {
    for k, cfg in google_identity_platform_oauth_idp_config.oidc : k => cfg.id
  }

  saml_idp_config_ids = {
    for k, cfg in google_identity_platform_inbound_saml_config.saml : k => cfg.id
  }

  bridge_resource_ids = merge(
    var.manage_identity_platform_config ? {
      identity_platform_config = google_identity_platform_config.default[0].id
    } : {},
    {
      for k, id in local.tenant_ids : "tenant_${k}" => id
    },
    {
      for k, id in local.oidc_idp_config_ids : "oidc_${k}" => id
    },
    {
      for k, id in local.saml_idp_config_ids : "saml_${k}" => id
    },
  )
}

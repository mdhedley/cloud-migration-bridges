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

  bridge_slug                 = "azure-cosmos-nosql"
  source_cloud                = "azure"
  listen_port                 = var.listen_port
  enable_immutable_audit_sink = var.enable_immutable_audit_sink
  allow_destructive_dev       = var.allow_destructive_dev
  audit_log_raw_keys          = var.audit_log_raw_keys
  audit_read_sample_rate      = var.audit_read_sample_rate
  audit_config_services       = var.audit_config_services
  oidc_audiences              = var.oidc_audiences
  direct_path_enabled         = var.direct_path_enabled

  app_env_var_keys = ["COSMOS_ENDPOINT"]
  app_endpoint_env_vars = {
    AZURE_STORAGE_TABLE_ENDPOINT = "__BRIDGE_ENDPOINT__/bridge"
  }
  extra_env_vars   = local.extra_env_vars
  gcp_resource_ids = local.provisioned_resource_ids
  stage2_extra_config = {
    firestore_database_id    = var.firestore_database_id
    large_item_overflow_mode = var.large_item_overflow_mode
    databases_json           = jsonencode(var.databases)
    tables_json              = jsonencode(var.tables)
  }
}

# =============================================================================
# Firestore Native Resources (Exact Collection Names, No db__ Prefix)
# =============================================================================

resource "google_firestore_database" "this" {
  count = var.backend_profile == "firestore-native" && var.create_firestore_database ? 1 : 0

  project                 = var.project_id
  name                    = var.firestore_database_id
  location_id             = var.region
  type                    = "FIRESTORE_NATIVE"
  delete_protection_state = local.effective_deletion_protection ? "DELETE_PROTECTION_ENABLED" : "DELETE_PROTECTION_DISABLED"
  deletion_policy         = local.effective_deletion_protection ? "ABANDON" : "DELETE"
}

resource "google_firestore_field" "ttl" {
  for_each = var.backend_profile == "firestore-native" ? local.exact_collection_names : toset([])

  project    = var.project_id
  database   = var.firestore_database_id
  collection = each.key
  field      = "_bridge_expire_at"

  ttl_config {}

  depends_on = [google_firestore_database.this]
}

resource "google_firestore_index" "composite" {
  for_each = var.backend_profile == "firestore-native" ? local.composite_index_entries : {}

  project    = var.project_id
  database   = var.firestore_database_id
  collection = each.value.collection

  dynamic "fields" {
    for_each = each.value.fields
    content {
      field_path = fields.value.field_path
      order      = fields.value.order
    }
  }

  depends_on = [google_firestore_database.this]
}

# =============================================================================
# Cloud Spanner Resources (Only when backend_profile == cloud-spanner + schemas)
# =============================================================================

resource "google_spanner_instance" "this" {
  count = var.backend_profile == "cloud-spanner" && local.has_backing_collections ? 1 : 0

  project          = var.project_id
  name             = "${var.name_prefix}-cosmos"
  config           = "regional-${var.region}"
  display_name     = "${var.name_prefix} Cosmos NoSQL"
  processing_units = var.spanner_processing_units
  labels           = module.shared.effective_labels
}

resource "google_spanner_database" "this" {
  count = var.backend_profile == "cloud-spanner" && local.has_backing_collections ? 1 : 0

  project             = var.project_id
  instance            = google_spanner_instance.this[0].name
  name                = "cosmos-nosql"
  deletion_protection = local.effective_deletion_protection

  ddl = [
    "CREATE TABLE bridge_documents (collection STRING(1024) NOT NULL, doc_id STRING(2048) NOT NULL, fields_json JSON NOT NULL, update_time TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true), expire_at TIMESTAMP, lsn INT64 NOT NULL) PRIMARY KEY (collection, doc_id)",
  ]
}

# =============================================================================
# Cloud Bigtable Resources (Only when backend_profile == cloud-bigtable + schemas)
# =============================================================================

resource "google_bigtable_instance" "this" {
  count = var.backend_profile == "cloud-bigtable" && local.has_backing_collections ? 1 : 0

  project             = var.project_id
  name                = "${var.name_prefix}-cosmos"
  deletion_protection = local.effective_deletion_protection
  labels              = module.shared.effective_labels

  cluster {
    cluster_id = "${var.name_prefix}-cosmos-c1"
    zone       = local.bigtable_zone
    num_nodes  = var.bigtable_num_nodes
  }
}

resource "google_bigtable_table" "this" {
  count = local.is_bigtable && local.has_backing_collections ? 1 : 0

  project       = var.project_id
  instance_name = google_bigtable_instance.this[0].name
  name          = local.bigtable_table_name

  column_family {
    family = "d"
  }
}

# =============================================================================
# Least-Privilege IAM Bindings for workload_sa_email
# =============================================================================

resource "google_project_iam_member" "firestore_user" {
  count = local.create_workload_iam && var.backend_profile == "firestore-native" ? 1 : 0

  project = var.project_id
  role    = "roles/datastore.user"
  member  = "serviceAccount:${var.workload_sa_email}"

  condition {
    title       = "scoped-firestore-db"
    description = "Scope Firestore access to target database only"
    expression  = "resource.name == \"projects/${var.project_id}/databases/${var.firestore_database_id}\" || resource.name.startsWith(\"projects/${var.project_id}/databases/${var.firestore_database_id}/\")"
  }
}

resource "google_spanner_database_iam_member" "spanner_user" {
  count = local.create_workload_iam && var.backend_profile == "cloud-spanner" && local.has_backing_collections ? 1 : 0

  project  = var.project_id
  instance = google_spanner_instance.this[0].name
  database = google_spanner_database.this[0].name
  role     = "roles/spanner.databaseUser"
  member   = "serviceAccount:${var.workload_sa_email}"
}

resource "google_bigtable_table_iam_member" "bigtable_user" {
  count = local.create_workload_iam && var.backend_profile == "cloud-bigtable" && local.has_backing_collections ? 1 : 0

  project       = var.project_id
  instance_name = google_bigtable_instance.this[0].name
  table         = google_bigtable_table.this[0].name
  role          = "roles/bigtable.user"
  member        = "serviceAccount:${var.workload_sa_email}"
}

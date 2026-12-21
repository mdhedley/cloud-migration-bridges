# =============================================================================
# Backing NoSQL Resources (Firestore Enterprise / Spanner / Bigtable)
# =============================================================================

resource "google_firestore_database" "this" {
  count = local.manage_firestore_db ? 1 : 0

  project                           = var.project_id
  name                              = var.firestore_database_id
  location_id                       = var.region
  type                              = "FIRESTORE_NATIVE"
  concurrency_mode                  = "OPTIMISTIC"
  point_in_time_recovery_enablement = "POINT_IN_TIME_RECOVERY_ENABLED"
  deletion_policy                   = var.auto_provision_dev ? "DELETE" : "ABANDON"
}

resource "google_firestore_index" "gsi" {
  for_each = local.is_firestore ? { for pair in local.firestore_gsi_pairs : pair.key => pair } : {}

  project    = var.project_id
  database   = local.manage_firestore_db ? google_firestore_database.this[0].name : var.firestore_database_id
  collection = each.value.collection

  fields {
    field_path = each.value.hash_key
    order      = "ASCENDING"
  }

  dynamic "fields" {
    for_each = each.value.range_key != null ? [each.value.range_key] : []
    content {
      field_path = fields.value
      order      = "ASCENDING"
    }
  }
}

resource "google_firestore_field" "ttl" {
  for_each = local.firestore_ttls

  project    = var.project_id
  database   = local.manage_firestore_db ? google_firestore_database.this[0].name : var.firestore_database_id
  collection = each.value.name
  field      = each.value.ttl_attribute

  ttl_config {}
}

resource "google_spanner_instance" "this" {
  count = local.is_spanner ? 1 : 0

  project          = var.project_id
  name             = local.spanner_instance_name
  config           = "regional-${var.region}"
  display_name     = "${var.name_prefix} DynamoDB Bridge"
  processing_units = var.spanner_processing_units
  labels           = var.labels
}

resource "google_spanner_database" "this" {
  count = local.is_spanner ? 1 : 0

  project             = var.project_id
  instance            = google_spanner_instance.this[0].name
  name                = local.spanner_database_name
  deletion_protection = !var.auto_provision_dev

  ddl = [
    "CREATE TABLE bridge_documents (collection STRING(1024) NOT NULL, doc_id STRING(2048) NOT NULL, fields_json JSON NOT NULL, update_time TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true), expire_at TIMESTAMP, lsn INT64 NOT NULL) PRIMARY KEY (collection, doc_id)",
  ]
}

resource "google_bigtable_instance" "this" {
  count = local.is_bigtable ? 1 : 0

  project             = var.project_id
  name                = local.bigtable_instance_name
  deletion_protection = !var.auto_provision_dev
  labels              = var.labels

  cluster {
    cluster_id   = "${local.bigtable_instance_name}-c1"
    zone         = coalesce(var.bigtable_zone, "${var.region}-a")
    num_nodes    = var.bigtable_num_nodes
    storage_type = "SSD"
  }
}

resource "google_bigtable_table" "this" {
  count = local.is_bigtable ? 1 : 0

  project       = var.project_id
  name          = local.bigtable_table_name
  instance_name = google_bigtable_instance.this[0].name

  column_family {
    family = "d"
  }
}

# =============================================================================
# Least-Privilege Backing Database IAM (Never owner/admin in production)
# =============================================================================

resource "google_project_iam_member" "firestore_user" {
  count = local.is_firestore && local.create_workload_iam ? 1 : 0

  project = var.project_id
  role    = "roles/datastore.user"
  member  = local.workload_sa_member

  condition {
    title       = "scoped-firestore-db"
    description = "Scope Firestore access to target database only"
    expression  = "resource.name == \"projects/${var.project_id}/databases/${var.firestore_database_id}\" || resource.name.startsWith(\"projects/${var.project_id}/databases/${var.firestore_database_id}/\")"
  }
}

resource "google_spanner_database_iam_member" "spanner_user" {
  count = local.is_spanner && local.create_workload_iam ? 1 : 0

  project  = var.project_id
  instance = google_spanner_instance.this[0].name
  database = google_spanner_database.this[0].name
  role     = "roles/spanner.databaseUser"
  member   = local.workload_sa_member
}

resource "google_bigtable_table_iam_member" "bigtable_user" {
  count = local.is_bigtable && local.create_workload_iam ? 1 : 0

  project       = var.project_id
  instance_name = google_bigtable_instance.this[0].name
  table         = google_bigtable_table.this[0].name
  role          = "roles/bigtable.user"
  member        = local.workload_sa_member
}

# =============================================================================
# Shared Foundation Composition (../_shared)
# =============================================================================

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
  allow_destructive_dev           = var.allow_destructive_dev
  workload_sa_email               = var.workload_sa_email
  bridge_image_tag                = var.bridge_image_tag
  vpc_network_id                  = var.vpc_network_id
  workload_identity_pool_id       = var.workload_identity_pool_id
  vpc_subnetwork_id               = var.vpc_subnetwork_id
  manage_project_iam_audit_config = var.manage_project_iam_audit_config
  labels                          = var.labels

  bridge_slug                 = "aws-dynamodb"
  source_cloud                = "aws"
  listen_port                 = var.listen_port
  enable_immutable_audit_sink = var.enable_immutable_audit_sink
  audit_config_services       = local.audit_services

  app_env_var_keys = [
    "AWS_ENDPOINT_URL_DYNAMODB",
    "AWS_ENDPOINT_URL_DYNAMODB_STREAMS",
    "AWS_ENDPOINT_URL_STS",
  ]
  extra_env_vars   = local.extra_env_vars
  gcp_resource_ids = local.backing_resource_ids
  stage2_extra_config = {
    firestore_database_id = var.firestore_database_id
    hash_prefix_buckets   = tostring(var.hash_prefix_buckets)
    tables_json           = jsonencode([for t in var.tables : t.name])
  }
}

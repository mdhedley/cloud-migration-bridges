locals {
  create_workload_iam = var.enable_workload_iam == false ? false : (var.enable_workload_iam == true ? true : var.workload_sa_email != null)

  is_firestore = var.backend_profile == "firestore-native"
  is_spanner   = var.backend_profile == "cloud-spanner"
  is_bigtable  = var.backend_profile == "cloud-bigtable"

  runtime_backend_profile = (
    local.is_spanner ? "SPANNER" :
    local.is_bigtable ? "BIGTABLE" :
    "FIRESTORE_ENTERPRISE"
  )

  audit_services = (
    local.is_spanner ? ["spanner.googleapis.com"] :
    local.is_bigtable ? ["bigtable.googleapis.com"] :
    ["datastore.googleapis.com"] # GCP IAM Data Access audit config uses datastore.googleapis.com for Firestore
  )

  manage_firestore_db = local.is_firestore && var.create_firestore_database

  firestore_db_resource_id = (
    local.manage_firestore_db
    ? google_firestore_database.this[0].id
    : "projects/${var.project_id}/databases/${var.firestore_database_id}"
  )

  firestore_gsi_pairs = flatten([
    for tbl in var.tables : [
      for gsi in tbl.global_secondary_indexes : {
        key        = "${tbl.name}:${gsi.name}"
        collection = tbl.name
        hash_key   = gsi.hash_key
        range_key  = gsi.range_key
      }
    ]
  ])

  firestore_ttls = {
    for tbl in var.tables : tbl.name => tbl
    if local.is_firestore && tbl.ttl_attribute != null
  }

  spanner_instance_name  = "${var.name_prefix}-ddb-spanner"
  spanner_database_name  = "${replace(var.name_prefix, "-", "_")}_ddb"
  bigtable_instance_name = "${var.name_prefix}-ddb-bt"
  bigtable_table_name    = "bridge_kv"

  tables_catalog_json = jsonencode([
    for tbl in var.tables : {
      name = tbl.name
      pk = {
        name = tbl.hash_key
        type = tbl.hash_key_type
      }
      sk = tbl.range_key != null ? {
        name = tbl.range_key
        type = tbl.range_key_type
      } : null
      gsis = {
        for gsi in tbl.global_secondary_indexes : gsi.name => {
          name  = gsi.name
          isGsi = true
          pk = {
            name = gsi.hash_key
            type = gsi.hash_key_type
          }
          sk = gsi.range_key != null ? {
            name = gsi.range_key
            type = gsi.range_key_type
          } : null
          projectionType = gsi.projection_type
        }
      }
      streamEnabled = tbl.stream_enabled
      ttlAttribute  = tbl.ttl_attribute != null ? tbl.ttl_attribute : ""
      ttlEnabled    = tbl.ttl_attribute != null
    }
  ])

  backing_resource_ids = merge(
    local.is_firestore ? {
      firestore_database = local.firestore_db_resource_id
    } : {},
    local.is_spanner ? {
      spanner_instance = "projects/${var.project_id}/instances/${google_spanner_instance.this[0].name}"
      spanner_database = "projects/${var.project_id}/instances/${google_spanner_instance.this[0].name}/databases/${google_spanner_database.this[0].name}"
    } : {},
    local.is_bigtable ? {
      bigtable_instance = google_bigtable_instance.this[0].id
      bigtable_table    = google_bigtable_table.this[0].id
    } : {},
  )

  workload_sa_member = var.workload_sa_email != null ? "serviceAccount:${var.workload_sa_email}" : null

  extra_env_vars = merge(
    {
      BACKEND_PROFILE       = local.runtime_backend_profile
      FIRESTORE_DATABASE_ID = var.firestore_database_id
      STRICT_DDB_ITEM_LIMIT = "true"
      HASH_PREFIX_BUCKETS   = tostring(var.hash_prefix_buckets)
    },
    length(var.tables) > 0 ? {
      BRIDGE_DDB_TABLES_JSON = local.tables_catalog_json
    } : {},
    local.is_spanner ? {
      SPANNER_INSTANCE_ID = local.spanner_instance_name
      SPANNER_DATABASE_ID = local.spanner_database_name
    } : {},
    local.is_bigtable ? {
      BIGTABLE_INSTANCE_ID = local.bigtable_instance_name
      BIGTABLE_TABLE_NAME  = local.bigtable_table_name
    } : {},
  )
}

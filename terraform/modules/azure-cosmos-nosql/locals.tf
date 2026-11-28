locals {
  has_backing_collections = length(var.databases) > 0 || length(var.tables) > 0

  cosmos_containers_flat = merge([
    for db_name, containers in var.databases : {
      for coll_name, spec in containers : "${db_name}/${coll_name}" => {
        database            = db_name
        container           = coll_name
        partition_key_paths = spec.partition_key_paths
        default_ttl         = spec.default_ttl
        composite_indexes   = spec.composite_indexes
      }
    }
  ]...)

  # Exact Cosmos collection names (never prefixed with db__) plus Azure Table names for Firestore TTL.
  exact_collection_names = toset(concat(
    [for _, c in local.cosmos_containers_flat : c.container],
    var.tables
  ))

  composite_index_entries = merge([
    for key, c in local.cosmos_containers_flat : {
      for idx, spec in c.composite_indexes : "${key}#${idx}" => {
        collection = c.container
        fields     = spec.fields
      }
    }
  ]...)

  catalog_payload = local.has_backing_collections ? jsonencode({
    databases = {
      for db_name, containers in var.databases : db_name => {
        for coll_name, spec in containers : coll_name => {
          partition_key_paths = spec.partition_key_paths
          default_ttl         = spec.default_ttl
        }
      }
    }
    tables = var.tables
  }) : ""

  extra_env_vars = merge(
    {
      LARGE_ITEM_OVERFLOW_MODE = var.large_item_overflow_mode
      FIRESTORE_DATABASE_ID    = var.firestore_database_id
    },
    local.has_backing_collections ? {
      BRIDGE_COSMOS_CATALOG_JSON = local.catalog_payload
    } : {},
    var.backend_profile == "cloud-spanner" && local.has_backing_collections ? {
      SPANNER_INSTANCE = google_spanner_instance.this[0].name
      SPANNER_DATABASE = google_spanner_database.this[0].name
    } : {},
    var.backend_profile == "cloud-bigtable" && local.has_backing_collections ? {
      BIGTABLE_INSTANCE = google_bigtable_instance.this[0].name
    } : {},
  )

  provisioned_resource_ids = merge(
    var.backend_profile == "firestore-native" && var.create_firestore_database ? {
      firestore_database = google_firestore_database.this[0].id
    } : {},
    var.backend_profile == "cloud-spanner" && local.has_backing_collections ? {
      spanner_instance = google_spanner_instance.this[0].id
      spanner_database = google_spanner_database.this[0].id
    } : {},
    var.backend_profile == "cloud-bigtable" && local.has_backing_collections ? merge(
      { bigtable_instance = google_bigtable_instance.this[0].id },
      { for name in local.exact_collection_names : "bigtable_table_${name}" => google_bigtable_table.this[name].id }
    ) : {},
  )

  bigtable_zone = coalesce(var.bigtable_zone, "${var.region}-b")
}

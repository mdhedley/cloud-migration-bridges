locals {
  workload_sa_member = (
    try(trimspace(var.workload_sa_email) != "", false)
    ? "serviceAccount:${trimspace(var.workload_sa_email)}"
    : null
  )

  container_specs = {
    for c in var.containers : c.name => {
      name = c.name
      bucket_name = (
        c.bucket_name != null
        ? c.bucket_name
        : trim(substr("${var.project_id}-${var.name_prefix}-az-${replace(lower(c.name), "/[^a-z0-9-]/", "-")}", 0, 63), "-")
      )
      location                    = c.location != null ? c.location : var.region
      storage_class               = c.storage_class
      versioning_enabled          = c.versioning_enabled
      soft_delete_retention_days  = c.soft_delete_retention_days
      staging_cleanup_days        = c.staging_cleanup_days
      kms_key_name                = c.kms_key_name != null ? c.kms_key_name : var.sts_session_kms_key_id
      uniform_bucket_level_access = c.uniform_bucket_level_access
    }
  }

  kms_key_names = toset(compact([
    for c in local.container_specs : c.kms_key_name
  ]))

  bridge_resource_ids = merge(
    { for k, b in google_storage_bucket.container : "bucket_${k}" => b.id },
  )
}

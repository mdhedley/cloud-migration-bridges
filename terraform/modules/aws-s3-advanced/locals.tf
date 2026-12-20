locals {
  create_workload_iam = var.enable_workload_iam == false ? false : (var.enable_workload_iam == true ? true : var.workload_sa_email != null)

  workload_sa_member = (
    try(trimspace(var.workload_sa_email) != "", false)
    ? "serviceAccount:${trimspace(var.workload_sa_email)}"
    : null
  )

  bucket_specs = {
    for b in var.buckets : b.name => {
      name = b.name
      bucket_name = (
        b.bucket_name != null
        ? b.bucket_name
        : trim(substr("${var.project_id}-${var.name_prefix}-s3-${replace(lower(b.name), "/[^a-z0-9-]/", "-")}", 0, 63), "-")
      )
      location                        = b.location != null ? b.location : var.region
      storage_class                   = b.storage_class
      versioning_enabled              = b.versioning_enabled || b.object_lock_enabled
      object_lock_enabled             = b.object_lock_enabled
      lock_bucket_retention_policy    = b.lock_bucket_retention_policy
      default_retention_days          = b.default_retention_days
      default_retention_mode          = b.default_retention_mode
      abort_incomplete_multipart_days = b.abort_incomplete_multipart_days
      kms_key_name                    = b.kms_key_name != null ? b.kms_key_name : var.cmek_kms_key_id
    }
  }

  kms_key_names = toset(compact([
    for b in local.bucket_specs : b.kms_key_name
  ]))

  bridge_resource_ids = {
    for k, b in google_storage_bucket.s3_bucket : "bucket_${k}" => b.id
  }

  service_agent_project_number = var.enable_cmek_service_agent_iam ? (var.project_number != null ? var.project_number : data.google_project.cmek_dlq[0].number) : null
  gcs_service_agent            = local.service_agent_project_number != null ? "serviceAccount:service-${local.service_agent_project_number}@gs-project-accounts.iam.gserviceaccount.com" : null
}

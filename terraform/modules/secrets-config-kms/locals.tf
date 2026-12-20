locals {
  create_workload_iam = var.enable_workload_iam == false ? false : (var.enable_workload_iam == true ? true : var.workload_sa_email != null)

  workload_sa_member = (
    try(trimspace(var.workload_sa_email) != "", false)
    ? "serviceAccount:${trimspace(var.workload_sa_email)}"
    : null
  )

  # Map hierarchical AWS Secrets Manager / SSM paths using canonical "_--_" delimiter.
  secret_specs = merge(
    {
      for s in var.secrets : "secret:${s.name}" => {
        secret_id             = trim(substr(replace(replace(trimprefix(s.name, "/"), "/", "_--_"), "/[^a-zA-Z0-9_-]/", "-"), 0, 255), "-")
        replication_locations = s.replication_locations
        kms_key_name          = s.kms_key_name != null ? s.kms_key_name : var.cmek_kms_key_id
        labels                = merge(var.labels, s.labels)
      }
    },
    {
      for p in var.ssm_parameters : "ssm:${p.name}" => {
        secret_id             = trim(substr("ssm_--_${replace(replace(trimprefix(p.name, "/"), "/", "_--_"), "/[^a-zA-Z0-9_-]/", "-")}", 0, 255), "-")
        replication_locations = []
        kms_key_name          = p.kms_key_name != null ? p.kms_key_name : var.cmek_kms_key_id
        labels                = merge(var.labels, { "ssm-parameter" = "true" })
      }
    },
  )

  kms_key_specs = {
    for k in var.kms_keys : k.name => k
  }

  effective_key_ring_name = coalesce(var.kms_key_ring_name, "${var.name_prefix}-bridge-keyring")

  bridge_resource_ids = merge(
    { for k, s in google_secret_manager_secret.managed_secret : "secret_${s.secret_id}" => s.id },
    length(var.kms_keys) > 0 ? {
      kms_key_ring = google_kms_key_ring.bridge_ring[0].id
    } : {},
    { for k, key in google_kms_crypto_key.bridge_key : "kms_key_${k}" => key.id },
  )

  secret_cmek_key_names        = toset(compact([for _, s in local.secret_specs : s.kms_key_name]))
  service_agent_project_number = var.enable_cmek_service_agent_iam ? (var.project_number != null ? var.project_number : data.google_project.cmek_dlq[0].number) : null
  sm_service_agent             = local.service_agent_project_number != null ? "serviceAccount:service-${local.service_agent_project_number}@gcp-sa-secretmanager.iam.gserviceaccount.com" : null
}

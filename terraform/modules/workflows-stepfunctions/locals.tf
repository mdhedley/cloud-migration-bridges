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

  use_cloud_tasks            = var.enable_distributed_map_queue || var.backend_profile == "cloud-workflows-plus-cloud-tasks"
  distributed_map_queue_name = "${var.name_prefix}-sfn-dist-map"

  audit_services = (
    var.enable_data_access_audit_logs
    ? compact([
      "workflows.googleapis.com",
      "workflowexecutions.googleapis.com",
      local.use_cloud_tasks ? "cloudtasks.googleapis.com" : "",
    ])
    : []
  )

  extra_env_vars = merge(
    {
      GCP_PROJECT_ID                 = var.project_id
      GCP_REGION                     = var.region
      ENABLE_STS_BROKER              = tostring(var.enable_sts_broker)
      ENABLE_AZURE_TRIGGER_ADAPTER   = tostring(var.enable_azure_trigger_adapter)
      EXECUTION_IDEMPOTENCY_TTL_DAYS = tostring(var.execution_idempotency_ttl_days)
    },
    local.use_cloud_tasks ? {
      CLOUD_TASKS_QUEUE = "projects/${var.project_id}/locations/${var.region}/queues/${local.distributed_map_queue_name}"
    } : {},
  )

  workflow_ids = {
    for k, wf in google_workflows_workflow.workflow : k => wf.id
  }

  bridge_resource_ids = merge(
    {
      for k, id in local.workflow_ids : "workflow_${k}" => id
    },
    local.use_cloud_tasks ? {
      distributed_map_queue = google_cloud_tasks_queue.distributed_map[0].id
    } : {},
  )
}

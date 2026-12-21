locals {
  create_workload_iam = var.enable_workload_iam == false ? false : (var.enable_workload_iam == true ? true : var.workload_sa_email != null)

  # CRITICAL SAFETY DEFAULT: AWS Lambda guarantees concurrency=1 per execution environment.
  effective_max_concurrency = coalesce(
    var.max_instance_request_concurrency,
    var.source_runtime == "aws-lambda" ? 1 : 80,
  )

  eventarc_triggers = {
    for k, t in var.triggers : k => merge(t, {
      trigger_name = trim(substr("${var.name_prefix}-ea-${replace(lower(k), "/[^a-z0-9-]/", "-")}", 0, 63), "-")
      ce_type = (
        t.type == "gcs_finalized"
        ? "google.cloud.storage.object.v1.finalized"
        : t.type == "firestore_written"
        ? "google.cloud.firestore.document.v1.written"
        : coalesce(t.event_type, "com.acme.custom.event")
      )
    })
    if contains(["gcs_finalized", "firestore_written", "eventarc_custom"], t.type)
  }

  effective_project_number = (
    var.deployment_topology == "cloud_run_internal"
    ? (var.project_number != null ? var.project_number : data.google_project.current[0].number)
    : null
  )

  pubsub_push_triggers = {
    for k, t in var.triggers : k => merge(t, {
      sub_name = trim(substr("${var.name_prefix}-ps-${replace(lower(k), "/[^a-z0-9-]/", "-")}", 0, 63), "-")
      topic_id = startswith(t.topic_name, "projects/") ? t.topic_name : "projects/${var.project_id}/topics/${t.topic_name}"
      push_endpoint = (
        t.target_uri != null
        ? t.target_uri
        : "https://${trim(substr("${var.name_prefix}-serverless-runtime-shims", 0, 49), "-")}-${local.effective_project_number}.${var.region}.run.app${t.target_path}"
      )
    })
    if t.type == "pubsub_push"
  }

  schedule_triggers = {
    for k, t in var.triggers : k => merge(t, {
      job_name = trim(substr("${var.name_prefix}-sch-${replace(lower(k), "/[^a-z0-9-]/", "-")}", 0, 63), "-")
      target_url = (
        t.target_uri != null
        ? t.target_uri
        : "https://${trim(substr("${var.name_prefix}-serverless-runtime-shims", 0, 49), "-")}-${local.effective_project_number}.${var.region}.run.app${t.target_path}"
      )
    })
    if t.type == "schedule"
  }

  dlq_push_triggers = {
    for k, t in local.pubsub_push_triggers : k => t
    if t.dead_letter_topic != null
  }
  dlq_topic_ids                = toset([for _, t in local.dlq_push_triggers : t.dead_letter_topic])
  service_agent_project_number = var.enable_dlq_service_agent_iam ? (var.project_number != null ? var.project_number : data.google_project.cmek_dlq[0].number) : null
  pubsub_service_agent         = local.service_agent_project_number != null ? "serviceAccount:service-${local.service_agent_project_number}@gcp-sa-pubsub.iam.gserviceaccount.com" : null

  workload_sa_member = var.workload_sa_email != null ? "serviceAccount:${var.workload_sa_email}" : null

  audit_services = length(var.audit_config_services) > 0 ? var.audit_config_services : [
    "run.googleapis.com",
    "eventarc.googleapis.com",
    "pubsub.googleapis.com",
  ]

  provisioned_resource_ids = merge(
    {
      for k, t in google_eventarc_trigger.eventarc : "eventarc_trigger_${replace(k, "/[^a-zA-Z0-9_]/", "_")}" => t.id
    },
    {
      for k, s in google_pubsub_subscription.push : "pubsub_push_${replace(k, "/[^a-zA-Z0-9_]/", "_")}" => s.id
    },
    {
      for k, j in google_cloud_scheduler_job.cron : "scheduler_job_${replace(k, "/[^a-zA-Z0-9_]/", "_")}" => j.id
    },
  )

  extra_env_vars = {
    LAMBDA_RUNTIME_LISTEN_ADDR = var.lambda_runtime_listen_addr
    SHIM_SOURCE_RUNTIME        = var.source_runtime
    SHIM_HTTP_FORMAT           = var.http_format
    SHIM_PUBSUB_TARGET         = var.pubsub_target
    SHIM_TIMEOUT_SECONDS       = tostring(var.timeout_seconds)
    SHIM_MAX_CONCURRENCY       = tostring(local.effective_max_concurrency)
  }

  cloud_run_service_name = trim(substr("${var.name_prefix}-serverless-runtime-shims", 0, 49), "-")
}

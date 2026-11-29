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

  effective_template_id = coalesce(
    try(trimspace(var.model_armor_template_id) != "", false) ? trimspace(var.model_armor_template_id) : null,
    "${var.name_prefix}-genai-armor",
  )

  effective_model_armor_template = (
    var.create_model_armor_template
    ? "projects/${var.project_id}/locations/${var.region}/templates/${local.effective_template_id}"
    : var.model_armor_template_id
  )

  audit_services = (
    var.enable_data_access_audit_logs
    ? ["aiplatform.googleapis.com", "modelarmor.googleapis.com"]
    : []
  )

  extra_env_vars = merge(
    {
      GCP_PROJECT_ID          = var.project_id
      GCP_REGION              = var.region
      ENABLE_STS_BROKER       = tostring(var.enable_sts_broker)
      MODEL_ARMOR_SCAN_OUTPUT = tostring(var.model_armor_scan_output)
    },
    local.effective_model_armor_template != null ? {
      MODEL_ARMOR_TEMPLATE = local.effective_model_armor_template
    } : {},
    length(var.model_routing_map) > 0 ? {
      MODEL_ROUTING_MAP = jsonencode(var.model_routing_map)
    } : {},
    length(var.vertex_fallback_locations) > 0 ? {
      VERTEX_FALLBACK_LOCATIONS = join(",", var.vertex_fallback_locations)
    } : {},
  )

  bridge_resource_ids = (
    var.create_model_armor_template
    ? { model_armor_template = google_model_armor_template.guardrail[0].id }
    : {}
  )
}

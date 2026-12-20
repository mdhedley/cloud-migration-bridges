locals {
  create_workload_iam = var.enable_workload_iam == false ? false : (var.enable_workload_iam == true ? true : var.workload_sa_email != null)

  hubs_by_name = {
    for h in var.event_hubs : h.name => {
      name                 = h.name
      sanitized_name       = replace(replace(replace(lower(trimspace(h.name)), ".", "-"), "/", "-"), "$", "-")
      pubsub_topic_name    = "eh-${replace(replace(replace(lower(trimspace(h.name)), ".", "-"), "/", "-"), "$", "-")}"
      partition_count      = h.partition_count
      retention_hours      = h.retention_hours
      retention_duration   = "${h.retention_hours * 3600}s"
      consumer_groups      = h.consumer_groups
      ack_deadline_seconds = h.ack_deadline_seconds
    }
  }

  partition_subscriptions_raw = flatten([
    for h in var.event_hubs : [
      for cg in h.consumer_groups : [
        for pid in range(h.partition_count) : {
          key           = "${h.name}:${cg}:${pid}"
          hub_name      = h.name
          consumer_grp  = cg
          cg_sanitized  = lower(trimspace(cg)) == "$default" || trimspace(cg) == "" ? "default" : trim(replace(replace(replace(replace(lower(trimspace(cg)), "/^\\$+/", ""), "$", "-"), ".", "-"), "/", "-"), "-")
          partition_idx = pid
          pubsub_sub_name = format(
            "eh-%s-cg-%s-p%d",
            replace(replace(replace(lower(trimspace(h.name)), ".", "-"), "/", "-"), "$", "-"),
            lower(trimspace(cg)) == "$default" || trimspace(cg) == "" ? "default" : trim(replace(replace(replace(replace(lower(trimspace(cg)), "/^\\$+/", ""), "$", "-"), ".", "-"), "/", "-"), "-"),
            pid,
          )
          retention_duration   = "${h.retention_hours * 3600}s"
          ack_deadline_seconds = h.ack_deadline_seconds
          pubsub_filter        = format("attributes._eh_part = %q", tostring(pid))
        }
      ]
    ]
  ])

  partition_subscriptions = {
    for item in local.partition_subscriptions_raw : item.key => item
  }

  all_subscription_ids = [
    for k, s in google_pubsub_subscription.partition : s.id
  ]

  audit_services = length(var.audit_config_services) > 0 ? var.audit_config_services : (
    var.backend_profile == "pubsub" || var.backend_profile == "cloud-pubsub"
    ? ["pubsub.googleapis.com"]
    : []
  )

  workload_sa_member = var.workload_sa_email != null ? "serviceAccount:${var.workload_sa_email}" : null

  provisioned_resource_ids = merge(
    {
      for name, t in google_pubsub_topic.hub : "eventhub_topic_${replace(name, "/[^a-zA-Z0-9_]/", "_")}" => t.id
    },
    {
      for key, s in google_pubsub_subscription.partition : "eventhub_subscription_${replace(key, "/[^a-zA-Z0-9_]/", "_")}" => s.id
    },
    {
      for name, s in google_pubsub_subscription.capture_gcs : "eventhub_capture_gcs_${replace(name, "/[^a-zA-Z0-9_]/", "_")}" => s.id
    },
    {
      for name, s in google_pubsub_subscription.capture_bigquery : "eventhub_capture_bq_${replace(name, "/[^a-zA-Z0-9_]/", "_")}" => s.id
    },
  )

  extra_env_vars = {
    BACKEND_PROFILE         = upper(var.backend_profile)
    DEFAULT_PARTITION_COUNT = tostring(var.default_partition_count)
    MAX_MESSAGE_BYTES       = tostring(var.max_batch_bytes)
    EVENT_HUBS_JSON = jsonencode([
      for h in var.event_hubs : {
        name           = h.name
        partitionCount = h.partition_count
        retentionHours = h.retention_hours
        consumerGroups = h.consumer_groups
      }
    ])
  }

  pubsub_cmek_key_names        = var.cmek_kms_key_id != null ? toset([var.cmek_kms_key_id]) : toset([])
  service_agent_project_number = var.enable_cmek_service_agent_iam ? (var.project_number != null ? var.project_number : data.google_project.cmek_dlq[0].number) : null
  pubsub_service_agent         = local.service_agent_project_number != null ? "serviceAccount:service-${local.service_agent_project_number}@gcp-sa-pubsub.iam.gserviceaccount.com" : null
}

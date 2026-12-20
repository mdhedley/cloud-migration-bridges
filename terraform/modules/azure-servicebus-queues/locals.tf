locals {
  create_workload_iam = var.enable_workload_iam == false ? false : (var.enable_workload_iam == true ? true : var.workload_sa_email != null)

  queue_specs = {
    for q in var.servicebus_queues : q.name => {
      name               = q.name
      sanitized          = replace(replace(replace(lower(trimspace(q.name)), ".", "-"), "/", "-"), "$", "-")
      ack_deadline       = min(max(q.lock_duration_seconds, 10), 600)
      ttl_duration       = "${q.message_ttl_seconds}s"
      requires_session   = q.requires_session
      enable_dlq         = q.enable_dlq
      native_dlq_enabled = q.enable_dlq && q.max_delivery_count >= 5 && q.max_delivery_count <= 100
      max_delivery_count = min(max(q.max_delivery_count, 5), 100)
    }
  }

  topic_specs = {
    for t in var.servicebus_topics : t.name => {
      name         = t.name
      sanitized    = replace(replace(replace(lower(trimspace(t.name)), ".", "-"), "/", "-"), "$", "-")
      ttl_duration = "${t.message_ttl_seconds}s"
    }
  }

  subscription_entries = flatten([
    for t in var.servicebus_topics : [
      for s in t.subscriptions : {
        key              = "${t.name}/${s.name}"
        topic_name       = t.name
        topic_sanitized  = replace(replace(replace(lower(trimspace(t.name)), ".", "-"), "/", "-"), "$", "-")
        sub_sanitized    = replace(replace(replace(lower(trimspace(s.name)), ".", "-"), "/", "-"), "$", "-")
        ack_deadline     = min(max(s.lock_duration_seconds, 10), 600)
        requires_session = s.requires_session
        enable_dlq       = s.enable_dlq
        native_dlq       = s.enable_dlq && s.max_delivery_count >= 5 && s.max_delivery_count <= 100
        max_delivery     = min(max(s.max_delivery_count, 5), 100)
        compiled_clauses = s.filter_type == "correlation" && s.correlation_filter != null ? compact([
          s.correlation_filter.content_type != null ? format("attributes.\"content-type\" = %q", s.correlation_filter.content_type) : "",
          s.correlation_filter.correlation_id != null ? format("attributes.\"correlation-id\" = %q", s.correlation_filter.correlation_id) : "",
          s.correlation_filter.subject != null ? format("attributes.\"_sb_subject\" = %q", s.correlation_filter.subject) : "",
          s.correlation_filter.reply_to != null ? format("attributes.\"_sb_reply_to\" = %q", s.correlation_filter.reply_to) : "",
          s.correlation_filter.session_id != null ? format("attributes.\"_sb_session_id\" = %q", s.correlation_filter.session_id) : "",
          s.correlation_filter.to != null ? format("attributes.\"_sb_to\" = %q", s.correlation_filter.to) : "",
          join(" AND ", [
            for pk in sort(keys(coalesce(s.correlation_filter.properties, {}))) :
            format("attributes.%q = %q", pk, s.correlation_filter.properties[pk])
          ]),
        ]) : []
      }
    ]
  ])

  subscription_specs = {
    for e in local.subscription_entries : e.key => merge(e, {
      pubsub_filter = length(e.compiled_clauses) == 0 ? null : (
        length(join(" AND ", e.compiled_clauses)) <= 256 ? join(" AND ", e.compiled_clauses) : null
      )
    })
  }

  storage_queue_specs = {
    for q in var.storage_queues : "${q.account_name}/${q.name}" => {
      account_sanitized = replace(replace(replace(lower(trimspace(q.account_name)), ".", "-"), "/", "-"), "$", "-")
      queue_sanitized   = replace(replace(replace(lower(trimspace(q.name)), ".", "-"), "/", "-"), "$", "-")
      ttl_duration      = "${q.message_ttl_seconds}s"
    }
  }

  all_subscription_ids = concat(
    [for k, s in google_pubsub_subscription.sb_queue_sub : s.id],
    [for k, s in google_pubsub_subscription.sb_topic_sub : s.id],
    [for k, s in google_pubsub_subscription.az_storage_sub : s.id],
  )

  cloud_tasks_queue_path = var.create_cloud_tasks_delay_queue ? "projects/${var.project_id}/locations/${var.region}/queues/${var.name_prefix}-servicebus-delayed" : ""

  workload_sa_member = var.workload_sa_email != null ? "serviceAccount:${var.workload_sa_email}" : null

  bridge_resource_ids = merge(
    { for k, r in google_pubsub_topic.sb_queue_topic : "sb_queue_topic_${replace(k, "-", "_")}" => r.id },
    { for k, r in google_pubsub_subscription.sb_queue_sub : "sb_queue_sub_${replace(k, "-", "_")}" => r.id },
    { for k, r in google_pubsub_topic.sb_topic : "sb_topic_${replace(k, "-", "_")}" => r.id },
    { for k, r in google_pubsub_subscription.sb_topic_sub : "sb_topic_sub_${replace(replace(k, "/", "_"), "-", "_")}" => r.id },
    { for k, r in google_pubsub_topic.az_storage_topic : "azq_topic_${replace(replace(k, "/", "_"), "-", "_")}" => r.id },
    var.create_cloud_tasks_delay_queue ? {
      cloud_tasks_delay_queue = google_cloud_tasks_queue.delayed_enqueue[0].id
    } : {},
  )

  pubsub_cmek_key_names        = var.cmek_kms_key_id != null ? toset([var.cmek_kms_key_id]) : toset([])
  native_dlq_queues            = { for k, v in local.queue_specs : k => v if v.native_dlq_enabled }
  native_dlq_topic_subs        = { for k, v in local.subscription_specs : k => v if v.native_dlq }
  service_agent_project_number = (var.enable_cmek_service_agent_iam || var.enable_dlq_service_agent_iam) ? (var.project_number != null ? var.project_number : data.google_project.cmek_dlq[0].number) : null
  pubsub_service_agent         = local.service_agent_project_number != null ? "serviceAccount:service-${local.service_agent_project_number}@gcp-sa-pubsub.iam.gserviceaccount.com" : null
}

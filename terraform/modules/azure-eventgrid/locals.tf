locals {
  create_workload_iam = var.enable_workload_iam == false ? false : (var.enable_workload_iam == true ? true : var.workload_sa_email != null)

  audit_services = (
    length(var.audit_config_services) > 0
    ? var.audit_config_services
    : ["eventarc.googleapis.com", "eventarcpublishing.googleapis.com", "pubsub.googleapis.com"]
  )

  workload_sa_member = (
    var.workload_sa_email != null
    ? (trimspace(var.workload_sa_email) != "" ? "serviceAccount:${trimspace(var.workload_sa_email)}" : null)
    : null
  )

  # Eventarc Message Buses (from custom_topics with backend == "eventarc" + event_domains)
  eventarc_custom_buses = {
    for k, v in var.custom_topics : "topic:${k}" => {
      bus_id        = trim(substr(replace(lower("${var.name_prefix}-eg-${k}"), "/[^a-z0-9-]/", "-"), 0, 63), "-")
      display_name  = v.display_name != null ? v.display_name : "Azure Event Grid topic ${k}"
      effective_kms = v.kms_key_name != null ? v.kms_key_name : var.cmek_kms_key_id
      logical_name  = k
    } if v.backend == "eventarc"
  }

  eventarc_domain_buses = {
    for k, v in var.event_domains : "domain:${k}" => {
      bus_id        = trim(substr(replace(lower("${var.name_prefix}-eg-dom-${k}"), "/[^a-z0-9-]/", "-"), 0, 63), "-")
      display_name  = v.display_name != null ? v.display_name : "Azure Event Grid domain ${k}"
      effective_kms = v.kms_key_name != null ? v.kms_key_name : var.cmek_kms_key_id
      logical_name  = k
    }
  }

  eventarc_buses = merge(local.eventarc_custom_buses, local.eventarc_domain_buses)

  # Optional Pub/Sub-backed custom topics
  pubsub_custom_topics = {
    for k, v in var.custom_topics : k => {
      topic_name    = trim(substr(replace(lower("${var.name_prefix}-eg-${k}"), "/[^a-z0-9-._~%+]/", "-"), 0, 255), "-")
      effective_kms = v.kms_key_name != null ? v.kms_key_name : var.cmek_kms_key_id
    } if v.backend == "pubsub"
  }

  # Push subscriptions (Eventarc Pipelines + CEL Enrollments)
  custom_push_entries = flatten([
    for t_key, t_val in var.custom_topics : [
      for s_key, s_val in t_val.push_subscriptions : {
        key                = "topic:${t_key}:${s_key}"
        bus_key            = "topic:${t_key}"
        pipeline_id        = trim(substr(replace(lower("${var.name_prefix}-egp-${t_key}-${s_key}"), "/[^a-z0-9-]/", "-"), 0, 63), "-")
        enrollment_id      = trim(substr(replace(lower("${var.name_prefix}-ege-${t_key}-${s_key}"), "/[^a-z0-9-]/", "-"), 0, 63), "-")
        display_name       = "Event Grid ${t_key} -> ${s_key}"
        endpoint_type      = s_val.endpoint_type
        uri                = s_val.uri
        cel_match          = s_val.cel_filter
        max_retry_attempts = s_val.max_retry_attempts
      }
    ] if t_val.backend == "eventarc"
  ])

  domain_push_entries = flatten([
    for d_key, d_val in var.event_domains : [
      for dt_key, dt_val in d_val.domain_topics : {
        key                = "domain:${d_key}:${dt_key}"
        bus_key            = "domain:${d_key}"
        pipeline_id        = trim(substr(replace(lower("${var.name_prefix}-egdp-${d_key}-${dt_key}"), "/[^a-z0-9-]/", "-"), 0, 63), "-")
        enrollment_id      = trim(substr(replace(lower("${var.name_prefix}-egde-${d_key}-${dt_key}"), "/[^a-z0-9-]/", "-"), 0, 63), "-")
        display_name       = "Event Grid Domain ${d_key} tenant ${dt_key}"
        endpoint_type      = dt_val.endpoint_type
        uri                = dt_val.uri
        cel_match          = "message.egdomaintopic == ${jsonencode(dt_key)}"
        max_retry_attempts = dt_val.max_retry_attempts
      }
    ]
  ])

  push_subscriptions_by_key = {
    for item in concat(local.custom_push_entries, local.domain_push_entries) : item.key => item
  }

  # Namespaces Pull Delivery (Pub/Sub topics + pull subscriptions + DLQs)
  namespace_topic_entries = flatten([
    for ns_key, ns_val in var.namespaces : [
      for t_key, t_val in ns_val.topics : {
        key           = "${ns_key}:${t_key}"
        ns_name       = ns_key
        topic_name    = t_key
        pubsub_name   = trim(substr(replace(lower("${var.name_prefix}-egns-${ns_key}-${t_key}"), "/[^a-z0-9-._~%+]/", "-"), 0, 255), "-")
        effective_kms = t_val.kms_key_name != null ? t_val.kms_key_name : var.cmek_kms_key_id
      }
    ]
  ])

  namespace_topics_by_key = {
    for item in local.namespace_topic_entries : item.key => item
  }

  namespace_sub_entries = flatten([
    for ns_key, ns_val in var.namespaces : [
      for t_key, t_val in ns_val.topics : [
        for s_key, s_val in t_val.pull_subscriptions : {
          key                   = "${ns_key}:${t_key}:${s_key}"
          topic_key             = "${ns_key}:${t_key}"
          sub_name              = s_key
          pubsub_sub_name       = trim(substr(replace(lower("${var.name_prefix}-egsub-${ns_key}-${t_key}-${s_key}"), "/[^a-z0-9-._~%+]/", "-"), 0, 255), "-")
          dlq_topic_name        = trim(substr(replace(lower("${var.name_prefix}-egdlq-${ns_key}-${t_key}-${s_key}"), "/[^a-z0-9-._~%+]/", "-"), 0, 255), "-")
          ack_deadline_seconds  = min(max(s_val.lock_duration_seconds, 10), 600)
          max_delivery_attempts = min(max(s_val.max_delivery_count, 5), 100)
          filter                = s_val.filter
          enable_dlq            = s_val.enable_dlq
          effective_kms         = t_val.kms_key_name != null ? t_val.kms_key_name : var.cmek_kms_key_id
        }
      ]
    ]
  ])

  namespace_subs_by_key = {
    for item in local.namespace_sub_entries : item.key => item
  }

  namespace_dlq_by_key = {
    for k, v in local.namespace_subs_by_key : k => v if v.enable_dlq
  }

  eventarc_message_bus_ids = merge(
    { for k, b in google_eventarc_message_bus.bus : local.eventarc_buses[k].logical_name => b.id },
    { for k, t in google_pubsub_topic.custom : k => t.id },
  )

  namespace_pubsub_subscriptions = {
    for k, s in google_pubsub_subscription.ns_sub : k => s.id
  }

  base_eventgrid_endpoint = lookup(module.shared.app_env_vars, "AZURE_EVENTGRID_ENDPOINT", "http://127.0.0.1:8086")

  topic_endpoints = merge(
    { for k, _ in var.custom_topics : k => "${local.base_eventgrid_endpoint}/topics/${k}/api/events" },
    { for k, _ in var.event_domains : k => "${local.base_eventgrid_endpoint}/domains/${k}/api/events" },
  )

  provisioned_resource_ids = merge(
    { for k, v in google_eventarc_message_bus.bus : "eventarc_bus_${k}" => v.id },
    { for k, v in google_eventarc_pipeline.push : "eventarc_pipeline_${k}" => v.id },
    { for k, v in google_eventarc_enrollment.push : "eventarc_enrollment_${k}" => v.id },
    { for k, v in google_pubsub_topic.custom : "pubsub_custom_${k}" => v.id },
    { for k, v in google_pubsub_topic.ns_topic : "pubsub_ns_topic_${k}" => v.id },
    { for k, v in google_pubsub_subscription.ns_sub : "pubsub_ns_sub_${k}" => v.id },
    { for k, v in google_pubsub_topic.ns_dlq : "pubsub_ns_dlq_${k}" => v.id },
  )

  extra_env_vars = {
    MAX_EVENT_BYTES = tostring(var.max_event_bytes)
  }

  eventarc_cmek_key_names      = toset(compact(concat([for _, b in local.eventarc_buses : b.effective_kms], [var.cmek_kms_key_id])))
  pubsub_cmek_key_names        = toset(compact(concat([for _, t in local.pubsub_custom_topics : t.effective_kms], [for _, t in local.namespace_topics_by_key : t.effective_kms], [for _, d in local.namespace_dlq_by_key : d.effective_kms])))
  service_agent_project_number = (var.enable_cmek_service_agent_iam || var.enable_dlq_service_agent_iam) ? (var.project_number != null ? var.project_number : data.google_project.cmek_dlq[0].number) : null
  eventarc_service_agent       = local.service_agent_project_number != null ? "serviceAccount:service-${local.service_agent_project_number}@gcp-sa-eventarc.iam.gserviceaccount.com" : null
  pubsub_service_agent         = local.service_agent_project_number != null ? "serviceAccount:service-${local.service_agent_project_number}@gcp-sa-pubsub.iam.gserviceaccount.com" : null
}

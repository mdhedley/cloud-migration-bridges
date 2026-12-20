locals {
  create_workload_iam = var.enable_workload_iam == false ? false : (var.enable_workload_iam == true ? true : var.workload_sa_email != null)

  streams_by_name = {
    for s in var.streams : s.name => {
      name                = s.name
      sanitized_name      = replace(replace(s.name, ".", "-"), "/", "-")
      pubsub_topic_name   = "kin-${replace(replace(s.name, ".", "-"), "/", "-")}"
      virtual_shard_count = s.virtual_shard_count
      retention_hours     = s.retention_hours
      retention_duration  = "${s.retention_hours * 3600}s"
      efo_consumers       = s.efo_consumers
    }
  }

  shard_subscriptions_raw = flatten([
    for s in var.streams : [
      for consumer in s.efo_consumers : [
        for shard_idx in range(s.virtual_shard_count) : {
          key                = "${s.name}:${consumer}:${shard_idx}"
          stream_name        = s.name
          consumer           = consumer
          shard_idx          = shard_idx
          shard_id           = format("shardId-%012d", shard_idx)
          pubsub_sub_name    = format("kin-%s-%s-shard-%012d", replace(replace(s.name, ".", "-"), "/", "-"), replace(replace(consumer, ".", "-"), "/", "-"), shard_idx)
          retention_duration = "${s.retention_hours * 3600}s"
          pubsub_filter      = format("attributes._kin_shard = %q", format("shardId-%012d", shard_idx))
        }
      ]
    ]
  ])

  shard_subscriptions = {
    for item in local.shard_subscriptions_raw : item.key => item
  }

  shard_sub_names = [for item in local.shard_subscriptions_raw : item.pubsub_sub_name]

  audit_services = length(var.audit_config_services) > 0 ? var.audit_config_services : concat(
    var.backend_profile == "pubsub" ? ["pubsub.googleapis.com"] : [],
    var.enable_cloud_monitoring_sink ? ["monitoring.googleapis.com"] : [],
  )

  workload_sa_member = var.workload_sa_email != null ? "serviceAccount:${var.workload_sa_email}" : null

  provisioned_resource_ids = merge(
    {
      for name, t in google_pubsub_topic.stream : "kinesis_topic_${replace(name, ".", "_")}" => t.id
    },
    {
      for key, s in google_pubsub_subscription.shard : "kinesis_subscription_${replace(key, "/[:.]/", "_")}" => s.id
    },
  )

  extra_env_vars = {
    BACKEND_PROFILE     = upper(var.backend_profile)
    VIRTUAL_SHARD_COUNT = tostring(var.virtual_shard_count)
    MAX_RECORD_BYTES    = tostring(var.max_record_bytes)
    KPL_DEAGGREGATE     = tostring(var.kpl_deaggregate)
    KINESIS_STREAMS_JSON = jsonencode([
      for s in var.streams : {
        name              = s.name
        virtualShardCount = s.virtual_shard_count
        retentionHours    = s.retention_hours
        efoConsumers      = s.efo_consumers
      }
    ])
  }
}

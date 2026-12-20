locals {
  create_workload_iam = var.enable_workload_iam == false ? false : (var.enable_workload_iam == true ? true : var.workload_sa_email != null)

  sqs_queues_by_name = {
    for q in var.queues : q.name => merge(q, {
      pubsub_name    = "sqs-${replace(q.name, ".", "-")}"
      is_fifo        = endswith(q.name, ".fifo")
      ack_deadline   = max(10, min(600, q.visibility_timeout_seconds))
      has_native_dlq = q.dead_letter_target != null && q.max_receive_count >= 5 && q.max_receive_count <= 100
    })
  }

  sqs_sub_names = [for q in var.queues : "sqs-${replace(q.name, ".", "-")}"]

  sns_topics_by_name = {
    for t in var.sns_topics : t.name => merge(t, {
      pubsub_name = "sns-${replace(t.name, ".", "-")}"
      is_fifo     = endswith(t.name, ".fifo")
    })
  }

  sns_subscriptions_raw = flatten([
    for t in var.sns_topics : [
      for s in t.subscriptions : {
        key           = "${t.name}:${s.id}"
        topic_name    = t.name
        is_fifo       = endswith(t.name, ".fifo")
        pubsub_sub_id = "sns-${replace(t.name, ".", "-")}-${replace(s.id, ".", "-")}"
        filter_policy = s.filter_policy
        decoded       = s.filter_policy == null ? null : (trimspace(s.filter_policy) == "" ? null : try(jsondecode(s.filter_policy), null))
      }
    ]
  ])

  # Intermediate per-key compiled clauses for non-$or policies and $or branches.
  sns_sub_norm_matchers = {
    for item in local.sns_subscriptions_raw : item.key => (
      item.decoded == null ? {} : (
        !can(keys(item.decoded)) ? {} : {
          for k in sort(keys(item.decoded)) : k => (
            k == "$or" ? [] : (
              !try(length(item.decoded[k]) > 0 && !can(keys(item.decoded[k])) && !can(tostring(item.decoded[k])), false) ? ["__INVALID__"] : [
                for m in item.decoded[k] : (
                  can(tostring(m)) ? format("attributes.%s = %s", k, jsonencode(tostring(m))) : (
                    can(m.prefix) && can(tostring(m.prefix)) ? format("hasPrefix(attributes.%s, %s)", k, jsonencode(tostring(m.prefix))) : (
                      can(m.exists) && can(tobool(m.exists)) ? (tobool(m.exists) ? "attributes:${k}" : "NOT attributes:${k}") : (
                        can(m["anything-but"]) && try(length(m["anything-but"]) > 0 && !can(keys(m["anything-but"])) && !can(tostring(m["anything-but"])), false) ? (
                          contains([for ab in m["anything-but"] : can(tostring(ab)) ? "ok" : "bad"], "bad")
                          ? "__INVALID__"
                          : format("(attributes:%s AND %s)", k, join(" AND ", [for ab in m["anything-but"] : format("attributes.%s != %s", k, jsonencode(tostring(ab)))]))
                          ) : (
                          can(m.numeric) && try(length(m.numeric) == 2 && !can(keys(m.numeric)) && !can(tostring(m.numeric)), false) ? (
                            try(tostring(m.numeric[0]), "") == "=" && can(tostring(m.numeric[1]))
                            ? format("attributes.%s = %s", k, jsonencode(tostring(m.numeric[1])))
                            : "__INVALID__"
                          ) : "__INVALID__"
                        )
                      )
                    )
                  )
                )
              ]
            )
          )
        }
      )
    )
  }

  sns_sub_or_branches = {
    for item in local.sns_subscriptions_raw : item.key => (
      item.decoded == null ? [] : (
        !can(keys(item.decoded)) ? [] : (
          !contains(keys(item.decoded), "$or") ? [] : (
            !try(length(item.decoded["$or"]) > 0 && !can(keys(item.decoded["$or"])) && !can(tostring(item.decoded["$or"])), false) ? [["__INVALID__"]] : [
              for branch in item.decoded["$or"] : (
                !can(keys(branch)) ? ["__INVALID__"] : (
                  length(keys(branch)) == 0 ? ["__INVALID__"] : [
                    for bk in sort(keys(branch)) : (
                      !try(length(branch[bk]) > 0 && !can(keys(branch[bk])) && !can(tostring(branch[bk])), false) ? "__INVALID__" : (
                        contains([
                          for m in branch[bk] : (
                            can(tostring(m)) ? "ok" : (
                              can(m.prefix) && can(tostring(m.prefix)) ? "ok" : (
                                can(m.exists) && can(tobool(m.exists)) ? "ok" : (
                                  can(m.numeric) && try(length(m.numeric) == 2 && !can(keys(m.numeric)) && !can(tostring(m.numeric)), false) && try(tostring(m.numeric[0]), "") == "=" && can(tostring(m.numeric[1])) ? "ok" : "bad"
                                )
                              )
                            )
                          )
                          ], "bad") ? "__INVALID__" : (
                          length(branch[bk]) == 1 ? [
                            for m in branch[bk] : (
                              can(tostring(m)) ? format("attributes.%s = %s", bk, jsonencode(tostring(m))) : (
                                can(m.prefix) && can(tostring(m.prefix)) ? format("hasPrefix(attributes.%s, %s)", bk, jsonencode(tostring(m.prefix))) : (
                                  can(m.exists) && can(tobool(m.exists)) ? (tobool(m.exists) ? "attributes:${bk}" : "NOT attributes:${bk}") :
                                  format("attributes.%s = %s", bk, jsonencode(tostring(m.numeric[1])))
                                )
                              )
                            )
                            ][0] : format("(%s)", join(" OR ", [
                              for m in branch[bk] : (
                                can(tostring(m)) ? format("attributes.%s = %s", bk, jsonencode(tostring(m))) : (
                                  can(m.prefix) && can(tostring(m.prefix)) ? format("hasPrefix(attributes.%s, %s)", bk, jsonencode(tostring(m.prefix))) : (
                                    can(m.exists) && can(tobool(m.exists)) ? (tobool(m.exists) ? "attributes:${bk}" : "NOT attributes:${bk}") :
                                    format("attributes.%s = %s", bk, jsonencode(tostring(m.numeric[1])))
                                  )
                                )
                              )
                          ]))
                        )
                      )
                    )
                  ]
                )
              )
            ]
          )
        )
      )
    )
  }

  sns_sub_compiled = {
    for item in local.sns_subscriptions_raw : item.key => (
      item.decoded == null ? null : (
        !can(keys(item.decoded)) ? null : (
          length(keys(item.decoded)) == 0 ? null : [
            for k in sort(keys(item.decoded)) : (
              k == "$or" ? (
                contains(flatten(local.sns_sub_or_branches[item.key]), "__INVALID__") ? "__INVALID__" : format("(%s)", join(" OR ", [
                  for bclauses in local.sns_sub_or_branches[item.key] : (
                    length(bclauses) == 1 ? bclauses[0] : format("(%s)", join(" AND ", bclauses))
                  )
                ]))
                ) : (
                contains(local.sns_sub_norm_matchers[item.key][k], "__INVALID__") ? "__INVALID__" : (
                  length(local.sns_sub_norm_matchers[item.key][k]) == 1
                  ? local.sns_sub_norm_matchers[item.key][k][0]
                  : format("(%s)", join(" OR ", local.sns_sub_norm_matchers[item.key][k]))
                )
              )
            )
          ]
        )
      )
    )
  }

  sns_subscriptions = {
    for item in local.sns_subscriptions_raw : item.key => {
      key           = item.key
      topic_name    = item.topic_name
      is_fifo       = item.is_fifo
      pubsub_sub_id = item.pubsub_sub_id
      filter_policy = item.filter_policy
      pubsub_filter = (
        local.sns_sub_compiled[item.key] == null
        ? null
        : (
          contains(local.sns_sub_compiled[item.key], "__INVALID__")
          ? null
          : (
            length(join(" AND ", local.sns_sub_compiled[item.key])) <= 256
            ? join(" AND ", local.sns_sub_compiled[item.key])
            : null
          )
        )
      )
    }
  }

  delay_queue_name = "${var.name_prefix}-sqs-delay"

  audit_services = length(var.audit_config_services) > 0 ? var.audit_config_services : concat(
    ["pubsub.googleapis.com"],
    var.enable_delayed_delivery ? ["cloudtasks.googleapis.com"] : [],
    var.enable_firestore_state ? ["datastore.googleapis.com"] : [],
  )

  workload_sa_member = var.workload_sa_email != null ? "serviceAccount:${var.workload_sa_email}" : null

  provisioned_resource_ids = merge(
    {
      for name, t in google_pubsub_topic.sqs_queue : "sqs_topic_${replace(name, ".", "_")}" => t.id
    },
    {
      for name, s in google_pubsub_subscription.sqs_queue : "sqs_subscription_${replace(name, ".", "_")}" => s.id
    },
    {
      for name, t in google_pubsub_topic.sns_topic : "sns_topic_${replace(name, ".", "_")}" => t.id
    },
    {
      for key, s in google_pubsub_subscription.sns_sub : "sns_subscription_${replace(key, "/[:.]/", "_")}" => s.id
    },
    var.enable_delayed_delivery ? {
      cloud_tasks_delay_queue = google_cloud_tasks_queue.sqs_delay[0].id
    } : {},
  )

  extra_env_vars = merge(
    {
      BACKEND_PROFILE       = "PUBSUB"
      DELAY_BACKEND         = var.enable_delayed_delivery ? "CLOUD_TASKS" : "MEMORY"
      FIFO_DEDUP_STORE      = var.enable_firestore_state ? "FIRESTORE" : "MEMORY"
      FIRESTORE_DATABASE_ID = var.firestore_database_id
      SQS_QUEUES_JSON       = jsonencode(var.queues)
      SNS_TOPICS_JSON       = jsonencode(var.sns_topics)
    },
    var.enable_delayed_delivery ? {
      CLOUD_TASKS_QUEUE = "projects/${var.project_id}/locations/${var.region}/queues/${local.delay_queue_name}"
    } : {},
  )

  pubsub_cmek_key_names        = var.cmek_kms_key_id != null ? toset([var.cmek_kms_key_id]) : toset([])
  dlq_sqs_queues               = { for k, v in local.sqs_queues_by_name : k => v if v.has_native_dlq }
  dlq_topic_names              = toset([for _, v in local.dlq_sqs_queues : "sqs-${replace(v.dead_letter_target, ".", "-")}"])
  service_agent_project_number = (var.enable_cmek_service_agent_iam || var.enable_dlq_service_agent_iam) ? (var.project_number != null ? var.project_number : data.google_project.cmek_dlq[0].number) : null
  pubsub_service_agent         = local.service_agent_project_number != null ? "serviceAccount:service-${local.service_agent_project_number}@gcp-sa-pubsub.iam.gserviceaccount.com" : null
}

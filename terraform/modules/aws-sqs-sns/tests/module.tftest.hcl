mock_provider "google" {
  mock_resource "google_logging_project_sink" {
    defaults = {
      writer_identity = "serviceAccount:service-123456789012@gcp-sa-logging.iam.gserviceaccount.com"
    }
  }
}

variables {
  project_id = "demo-sqssns-proj"
  region     = "us-central1"
}

run "empty_defaults_zero_resources_and_canonical_outputs" {
  command = apply

  assert {
    condition     = output.app_env_vars["AWS_ENDPOINT_URL_SQS"] == "http://127.0.0.1:8083"
    error_message = "Expected default AWS_ENDPOINT_URL_SQS on port 8083."
  }

  assert {
    condition     = output.app_env_vars["AWS_ENDPOINT_URL_SNS"] == "http://127.0.0.1:8083"
    error_message = "Expected default AWS_ENDPOINT_URL_SNS on port 8083."
  }

  assert {
    condition     = output.app_env_vars["AWS_ENDPOINT_URL_STS"] == "http://127.0.0.1:8083"
    error_message = "Expected default AWS_ENDPOINT_URL_STS on port 8083."
  }

  assert {
    condition     = output.cloud_run_sidecar_container != null && output.cloud_run_sidecar_container.resources.cpu_idle == false && output.k8s_native_sidecar_spec != null
    error_message = "Expected sidecar specs with cpu_idle = false under default sidecar_spec topology."
  }

  assert {
    condition     = output.internal_service_uri == null
    error_message = "Expected null internal_service_uri for sidecar_spec."
  }

  assert {
    condition     = length(google_pubsub_topic.sqs_queue) == 0 && length(google_pubsub_topic.sns_topic) == 0 && length(google_cloud_tasks_queue.sqs_delay) == 0
    error_message = "Expected zero Pub/Sub or Cloud Tasks resources with empty defaults."
  }

  assert {
    condition     = output.pubsub_seek_role_name != null
    error_message = "Expected custom Pub/Sub Seek role from _shared."
  }
}

run "queues_fifo_dlq_sns_cloud_tasks_firestore_and_iam" {
  command = plan

  variables {
    workload_sa_email       = "app@demo-sqssns-proj.iam.gserviceaccount.com"
    enable_delayed_delivery = true
    enable_firestore_state  = true
    queues = [
      {
        name = "orders"
      },
      {
        name               = "orders.fifo"
        dead_letter_target = "orders-dlq.fifo"
        max_receive_count  = 5
      },
      {
        name              = "orders-dlq.fifo"
        max_receive_count = 5
      },
      {
        name               = "dlq-src"
        dead_letter_target = "dlq-target"
        max_receive_count  = 2
      }
    ]
    sns_topics = [
      {
        name = "order-events"
        subscriptions = [
          {
            id       = "orders"
            endpoint = "orders"
          }
        ]
      }
    ]
  }

  assert {
    condition     = google_pubsub_subscription.sqs_queue["orders.fifo"].enable_message_ordering == true
    error_message = "Expected enable_message_ordering = true for .fifo queue."
  }

  assert {
    condition     = length(google_pubsub_subscription.sqs_queue["orders.fifo"].dead_letter_policy) == 1
    error_message = "Expected native Pub/Sub dead_letter_policy when max_receive_count >= 5."
  }

  assert {
    condition     = length(google_pubsub_subscription.sqs_queue["dlq-src"].dead_letter_policy) == 0
    error_message = "Expected native Pub/Sub dead_letter_policy omitted when max_receive_count < 5 (bridge-managed)."
  }

  assert {
    condition     = google_pubsub_topic_iam_member.sqs_publisher["orders"].role == "roles/pubsub.publisher"
    error_message = "Expected least-privilege roles/pubsub.publisher on SQS topic."
  }

  assert {
    condition     = google_pubsub_subscription_iam_member.sqs_subscriber["orders"].role == "roles/pubsub.subscriber"
    error_message = "Expected least-privilege roles/pubsub.subscriber on SQS subscription."
  }

  assert {
    condition     = google_pubsub_topic_iam_member.sns_publisher["order-events"].role == "roles/pubsub.publisher"
    error_message = "Expected least-privilege roles/pubsub.publisher on SNS topic."
  }

  assert {
    condition     = google_cloud_tasks_queue_iam_member.delay_enqueuer[0].role == "roles/cloudtasks.enqueuer"
    error_message = "Expected roles/cloudtasks.enqueuer when enable_delayed_delivery = true."
  }

  assert {
    condition = (
      google_project_iam_member.firestore_state_user[0].role == "roles/datastore.user" &&
      strcontains(google_project_iam_member.firestore_state_user[0].condition[0].expression, "projects/demo-sqssns-proj/databases/(default)")
    )
    error_message = "Expected database-scoped roles/datastore.user when enable_firestore_state = true."
  }
}

run "cloud_run_internal_topology_cpu_idle_false_and_resources_only" {
  command = plan

  variables {
    deployment_topology = "cloud_run_internal"
    auth_mode           = "FEDERATED_PRINCIPAL"
    vpc_network_id      = "projects/demo-sqssns-proj/global/networks/default"
    workload_sa_email   = "app@demo-sqssns-proj.iam.gserviceaccount.com"
  }

  assert {
    condition     = output.internal_service_uri != null
    error_message = "Expected non-null internal_service_uri for cloud_run_internal."
  }

  assert {
    condition     = output.cloud_run_sidecar_container == null
    error_message = "Expected null sidecar spec for cloud_run_internal."
  }
}

run "reject_passthrough_with_cloud_run_internal" {
  command = plan

  variables {
    workload_sa_email   = "app@demo-sqssns-proj.iam.gserviceaccount.com"
    deployment_topology = "cloud_run_internal"
    auth_mode           = "WORKLOAD_PASSTHROUGH"
    vpc_network_id      = "projects/demo-sqssns-proj/global/networks/default"
  }

  expect_failures = [
    var.auth_mode,
  ]
}

run "sns_filter_policy_fifo_and_max_receive_count_over_100" {
  command = plan

  variables {
    queues = [
      {
        name               = "high-retry"
        dead_letter_target = "high-retry-dlq"
        max_receive_count  = 101
      },
      {
        name = "high-retry-dlq"
      }
    ]
    sns_topics = [
      {
        name = "order-events"
        subscriptions = [
          {
            id            = "exact-and-array"
            endpoint      = "high-retry"
            filter_policy = "{\"event_type\":[\"order.created\",\"order.paid\"],\"kind\":[{\"prefix\":\"ord-\"}]}"
          },
          {
            id            = "or-and-numeric"
            endpoint      = "high-retry"
            filter_policy = "{\"$or\":[{\"tier\":[\"gold\"]},{\"count\":[{\"numeric\":[\"=\",1]}]}]}"
          }
        ]
      },
      {
        name = "fifo-events.fifo"
        subscriptions = [
          {
            id       = "fifo-sub"
            endpoint = "high-retry"
          }
        ]
      }
    ]
  }

  assert {
    condition     = length(google_pubsub_subscription.sqs_queue["high-retry"].dead_letter_policy) == 0
    error_message = "Expected native Pub/Sub dead_letter_policy omitted when max_receive_count > 100."
  }

  assert {
    condition     = google_pubsub_subscription.sns_sub["order-events:exact-and-array"].filter == "(attributes.event_type = \"order.created\" OR attributes.event_type = \"order.paid\") AND hasPrefix(attributes.kind, \"ord-\")"
    error_message = "Expected SNS filter_policy compiled into Pub/Sub filter expression."
  }

  assert {
    condition     = google_pubsub_subscription.sns_sub["order-events:or-and-numeric"].filter == "(attributes.tier = \"gold\" OR attributes.count = \"1\")"
    error_message = "Expected SNS $or and exact numeric filter_policy compiled into Pub/Sub filter expression."
  }

  assert {
    condition     = google_pubsub_subscription.sns_sub["fifo-events.fifo:fifo-sub"].enable_message_ordering == true
    error_message = "Expected enable_message_ordering = true for .fifo SNS subscription."
  }
}

run "cmek_decoupled_and_opt_in_service_agent_iam" {
  command = plan

  variables {
    project_id                    = "demo-sqs-proj"
    region                        = "us-central1"
    project_number                = "123456789012"
    sts_session_kms_key_id        = "projects/demo-sqs-proj/locations/us-central1/keyRings/r/cryptoKeys/sts"
    cmek_kms_key_id               = "projects/demo-sqs-proj/locations/us-central1/keyRings/r/cryptoKeys/pubsub-cmek"
    enable_cmek_service_agent_iam = true
    enable_dlq_service_agent_iam  = true
    queues = [
      {
        name               = "jobs"
        dead_letter_target = "jobs-dlq"
        max_receive_count  = 5
      },
      {
        name = "jobs-dlq"
      }
    ]
  }

  assert {
    condition     = google_pubsub_topic.sqs_queue["jobs"].kms_key_name == "projects/demo-sqs-proj/locations/us-central1/keyRings/r/cryptoKeys/pubsub-cmek"
    error_message = "Expected Pub/Sub topic to use cmek_kms_key_id, not sts_session_kms_key_id."
  }

  assert {
    condition     = google_kms_crypto_key_iam_member.pubsub_cmek_service_agent["projects/demo-sqs-proj/locations/us-central1/keyRings/r/cryptoKeys/pubsub-cmek"].member == "serviceAccount:service-123456789012@gcp-sa-pubsub.iam.gserviceaccount.com"
    error_message = "Expected Pub/Sub service agent CMEK encrypterDecrypter grant."
  }

  assert {
    condition     = google_pubsub_topic_iam_member.dlq_service_agent_publisher["sqs-jobs-dlq"].role == "roles/pubsub.publisher" && google_pubsub_subscription_iam_member.dlq_service_agent_subscriber["jobs"].role == "roles/pubsub.subscriber"
    error_message = "Expected Pub/Sub service agent DLQ publisher and subscriber grants."
  }
}

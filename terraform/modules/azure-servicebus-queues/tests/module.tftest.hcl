mock_provider "google" {}

run "sidecar_spec_filter_dlq_and_amqp_port_exposure" {
  command = plan

  variables {
    project_id  = "demo-migration-proj"
    region      = "us-central1"
    name_prefix = "orders"

    deployment_topology = "sidecar_spec"
    auth_mode           = "FEDERATED_PRINCIPAL"
    audit_profile       = "mutations_and_denials"
    schema_mode         = "BILINGUAL_NATIVE"

    servicebus_queues = [
      {
        name               = "orders"
        max_delivery_count = 10
        requires_session   = true
      },
      {
        name               = "high-retry"
        max_delivery_count = 150
      }
    ]

    servicebus_topics = [
      {
        name = "events"
        subscriptions = [
          {
            name               = "rush"
            max_delivery_count = 12
            filter_type        = "correlation"
            correlation_filter = {
              subject = "order.created"
              properties = {
                region = "eastus"
              }
            }
          },
          {
            name               = "oversized"
            max_delivery_count = 150
            filter_type        = "correlation"
            correlation_filter = {
              correlation_id = "corr-0123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789"
              subject        = "subj-0123456789012345678901234567890123456789012345678901234567890123456789012345678901234567890123456789"
              properties = {
                extra = "val-0123456789012345678901234567890123456789012345678901234567890123456789"
              }
            }
          },
          {
            name        = "sql-sub"
            filter_type = "sql"
            sql_filter  = "amount > 100"
          }
        ]
      }
    ]
  }

  assert {
    condition     = output.cloud_run_sidecar_container.ports.container_port == 8084
    error_message = "Expected HTTP/WS sidecar container port 8084."
  }

  assert {
    condition     = length(output.k8s_native_sidecar_spec.ports) == 2 && output.k8s_native_sidecar_spec.ports[0].containerPort == 8084 && output.k8s_native_sidecar_spec.ports[1].name == "amqp" && output.k8s_native_sidecar_spec.ports[1].containerPort == 5672
    error_message = "Expected k8s_native_sidecar_spec to expose both HTTP 8084 and AMQP 1.0 TCP 5672."
  }

  assert {
    condition     = output.bridge_env_vars["AMQP_TCP_ADDR"] == "127.0.0.1:5672" && output.app_env_vars["AZURE_SERVICEBUS_ENDPOINT"] == "http://127.0.0.1:8084" && output.app_env_vars["AZURE_SERVICEBUS_FULLY_QUALIFIED_NAMESPACE"] == "http://127.0.0.1:8084" && can(regex("^Endpoint=http://127\\.0\\.0\\.1:8084/;", output.app_env_vars["AZURE_SERVICEBUS_CONNECTION_STRING"])) && output.app_env_vars["AZURE_STORAGE_QUEUE_ENDPOINT"] == "http://127.0.0.1:8084"
    error_message = "Expected loopback AMQP_TCP_ADDR, AZURE_SERVICEBUS_ENDPOINT, AZURE_SERVICEBUS_FULLY_QUALIFIED_NAMESPACE, AZURE_SERVICEBUS_CONNECTION_STRING, and AZURE_STORAGE_QUEUE_ENDPOINT."
  }

  assert {
    condition     = google_pubsub_subscription.sb_queue_sub["orders"].enable_message_ordering == true && length(google_pubsub_subscription.sb_queue_sub["orders"].dead_letter_policy) == 1 && one(google_pubsub_subscription.sb_queue_sub["orders"].dead_letter_policy).max_delivery_attempts == 10
    error_message = "Expected orders queue subscription to enable ordering and native DLQ with 10 attempts."
  }

  assert {
    condition     = length(google_pubsub_subscription.sb_queue_sub["high-retry"].dead_letter_policy) == 0
    error_message = "Expected max_delivery_count > 100 to fall back to Stage 1 DLQ handling."
  }

  assert {
    condition     = google_pubsub_subscription.sb_topic_sub["events/rush"].filter == "attributes.\"_sb_subject\" = \"order.created\" AND attributes.\"region\" = \"eastus\"" && one(google_pubsub_subscription.sb_topic_sub["events/rush"].dead_letter_policy).max_delivery_attempts == 12
    error_message = "Expected CorrelationFilter compiled to Pub/Sub filter DSL with native DLQ."
  }

  assert {
    condition     = google_pubsub_subscription.sb_topic_sub["events/oversized"].filter == null && length(google_pubsub_subscription.sb_topic_sub["events/oversized"].dead_letter_policy) == 0
    error_message = "Expected oversized >256B CorrelationFilter and DLQ >100 to fall back to null/empty."
  }

  assert {
    condition     = google_pubsub_subscription.sb_topic_sub["events/sql-sub"].filter == null
    error_message = "Expected SQL filter to fall back to null for Stage 1 bridge evaluation."
  }
}

run "reject_cloud_run_internal_with_workload_passthrough" {
  command = plan

  variables {
    workload_sa_email   = "app@demo-migration-proj.iam.gserviceaccount.com"
    project_id          = "demo-migration-proj"
    region              = "us-central1"
    deployment_topology = "cloud_run_internal"
    auth_mode           = "WORKLOAD_PASSTHROUGH"
    vpc_network_id      = "projects/demo-migration-proj/global/networks/vpc-main"
  }

  expect_failures = [
    var.auth_mode,
  ]
}

run "cloud_run_internal_with_cloud_tasks_and_storage_queues" {
  command = plan

  variables {
    project_id                     = "demo-migration-proj"
    region                         = "us-central1"
    name_prefix                    = "sb"
    deployment_topology            = "cloud_run_internal"
    auth_mode                      = "VERIFIED_HMAC_MAPPING"
    vpc_network_id                 = "projects/demo-migration-proj/global/networks/vpc-main"
    workload_sa_email              = "app@demo-migration-proj.iam.gserviceaccount.com"
    create_cloud_tasks_delay_queue = true

    servicebus_queues = [
      {
        name = "orders"
      }
    ]

    servicebus_topics = [
      {
        name = "events"
        subscriptions = [
          {
            name = "all"
          }
        ]
      }
    ]

    storage_queues = [
      {
        name         = "workitems"
        account_name = "devstoreaccount1"
      }
    ]
  }

  assert {
    condition     = output.internal_service_uri != null && output.stage2_sdk_config.extra.amqp_tcp_port == "5672" && output.bridge_env_vars["CLOUD_TASKS_QUEUE_PATH"] == "projects/demo-migration-proj/locations/us-central1/queues/sb-servicebus-delayed"
    error_message = "Expected internal_service_uri, amqp_tcp_port, and CLOUD_TASKS_QUEUE_PATH to be populated."
  }

  assert {
    condition     = google_pubsub_topic_iam_member.sb_queue_publisher["orders"].role == "roles/pubsub.publisher" && google_pubsub_topic_iam_member.sb_queue_dlq_publisher["orders"].role == "roles/pubsub.publisher" && google_pubsub_topic_iam_member.sb_topic_publisher["events"].role == "roles/pubsub.publisher" && google_pubsub_topic_iam_member.sb_topic_sub_dlq_publisher["events/all"].role == "roles/pubsub.publisher" && google_pubsub_topic_iam_member.az_storage_publisher["devstoreaccount1/workitems"].role == "roles/pubsub.publisher"
    error_message = "Expected least-privilege resource-level roles/pubsub.publisher on primary, DLQ, and storage topics."
  }

  assert {
    condition     = google_pubsub_subscription_iam_member.sb_queue_subscriber["orders"].role == "roles/pubsub.subscriber" && google_pubsub_subscription_iam_member.sb_queue_viewer["orders"].role == "roles/pubsub.viewer" && google_pubsub_subscription_iam_member.sb_topic_subscriber["events/all"].role == "roles/pubsub.subscriber" && google_pubsub_subscription_iam_member.sb_topic_viewer["events/all"].role == "roles/pubsub.viewer" && google_pubsub_subscription_iam_member.az_storage_subscriber["devstoreaccount1/workitems"].role == "roles/pubsub.subscriber" && google_pubsub_subscription_iam_member.az_storage_viewer["devstoreaccount1/workitems"].role == "roles/pubsub.viewer"
    error_message = "Expected least-privilege resource-level roles/pubsub.subscriber and roles/pubsub.viewer on subscriptions."
  }

  assert {
    condition     = google_cloud_tasks_queue_iam_member.workload_cloudtasks_enqueuer[0].role == "roles/cloudtasks.enqueuer" && google_cloud_tasks_queue_iam_member.workload_cloudtasks_task_deleter[0].role == "roles/cloudtasks.taskDeleter"
    error_message = "Expected roles/cloudtasks.enqueuer and roles/cloudtasks.taskDeleter on Cloud Tasks delay queue."
  }
}

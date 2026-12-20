mock_provider "google" {
  mock_resource "google_logging_project_sink" {
    defaults = {
      writer_identity = "serviceAccount:service-123456789012@gcp-sa-logging.iam.gserviceaccount.com"
    }
  }
}

variables {
  project_id = "demo-serverless-proj"
  region     = "us-central1"
}

run "aws_lambda_safe_defaults_and_canonical_outputs" {
  command = apply

  assert {
    condition     = output.effective_max_concurrency == 1
    error_message = "Expected aws-lambda default max_instance_request_concurrency == 1."
  }

  assert {
    condition     = output.cloud_run_sidecar_container != null && output.k8s_native_sidecar_spec != null
    error_message = "Expected non-null sidecar specs in sidecar_spec topology."
  }

  assert {
    condition     = output.cloud_run_sidecar_container.resources.cpu_idle == true && output.cloud_run_sidecar_container.resources.startup_cpu_boost == true
    error_message = "Expected cpu_idle=true and startup_cpu_boost=true."
  }

  assert {
    condition     = output.bridge_env_vars["BRIDGE_LISTEN_ADDR"] == "127.0.0.1:8080" && output.bridge_env_vars["LAMBDA_RUNTIME_LISTEN_ADDR"] == "127.0.0.1:9001"
    error_message = "Expected :8080 ingress and :9001 loopback runtime API listen addresses."
  }

  assert {
    condition     = output.app_env_vars["SERVERLESS_SHIM_ENDPOINT"] == "http://127.0.0.1:8080" && output.app_env_vars["AWS_LAMBDA_RUNTIME_API"] == "127.0.0.1:9001"
    error_message = "Expected SERVERLESS_SHIM_ENDPOINT and AWS_LAMBDA_RUNTIME_API in app_env_vars."
  }

  assert {
    condition     = output.internal_service_uri == null
    error_message = "Expected null internal_service_uri in sidecar_spec topology."
  }
}

run "azure_functions_runtime_defaults_concurrency_80" {
  command = plan

  variables {
    source_runtime = "azure-functions"
  }

  assert {
    condition     = output.effective_max_concurrency == 80
    error_message = "Expected azure-functions default max_instance_request_concurrency == 80."
  }
}

run "triggers_oidc_iam_and_cloud_run_internal" {
  command = plan

  variables {
    deployment_topology = "cloud_run_internal"
    auth_mode           = "FEDERATED_PRINCIPAL"
    vpc_network_id      = "projects/demo-serverless-proj/global/networks/default"
    workload_sa_email   = "shim-runner@demo-serverless-proj.iam.gserviceaccount.com"
    timeout_seconds     = 300
    triggers = {
      s3_upload = {
        type   = "gcs_finalized"
        bucket = "demo-uploads"
      }
      firestore_orders = {
        type = "firestore_written"
      }
      sqs_orders = {
        type                  = "pubsub_push"
        shim_target           = "SQS"
        topic_name            = "orders-topic"
        ack_deadline_seconds  = 310
        dead_letter_topic     = "projects/demo-serverless-proj/topics/orders-dlq"
        max_delivery_attempts = 5
      }
      nightly = {
        type = "schedule"
        cron = "0 2 * * *"
      }
    }
  }

  assert {
    condition     = output.internal_service_uri != null && output.cloud_run_sidecar_container == null
    error_message = "Expected non-null internal_service_uri and null sidecar in cloud_run_internal."
  }

  assert {
    condition     = google_eventarc_trigger.eventarc["s3_upload"].name == "bridge-ea-s3-upload"
    error_message = "Expected Eventarc trigger for GCS finalized."
  }

  assert {
    condition     = google_pubsub_subscription.push["sqs_orders"].ack_deadline_seconds == 310
    error_message = "Expected Pub/Sub push subscription with ack_deadline_seconds == 310."
  }

  assert {
    condition     = !strcontains(google_pubsub_subscription.push["sqs_orders"].push_config[0].push_endpoint, "demo-serverless-proj") && !strcontains(google_cloud_scheduler_job.cron["nightly"].http_target[0].uri, "demo-serverless-proj")
    error_message = "Deterministic Cloud Run push/scheduler URLs must not interpolate project_id."
  }

  assert {
    condition     = google_cloud_scheduler_job.cron["nightly"].schedule == "0 2 * * *"
    error_message = "Expected Cloud Scheduler job for nightly cron."
  }

  assert {
    condition     = google_cloud_run_v2_service_iam_member.oidc_invoker[0].role == "roles/run.invoker" && google_project_iam_member.eventarc_receiver[0].role == "roles/eventarc.eventReceiver"
    error_message = "Expected least-privilege OIDC invoker and Eventarc eventReceiver IAM bindings."
  }
}

run "cloud_run_internal_explicit_project_number_urls" {
  command = plan

  variables {
    deployment_topology = "cloud_run_internal"
    auth_mode           = "FEDERATED_PRINCIPAL"
    vpc_network_id      = "projects/demo-serverless-proj/global/networks/prod-vpc"
    workload_sa_email   = "shim-sa@demo-serverless-proj.iam.gserviceaccount.com"
    project_number      = "123456789012"
    triggers = {
      sqs_orders = {
        type                 = "pubsub_push"
        topic_name           = "orders-topic"
        ack_deadline_seconds = 310
      }
      nightly = {
        type = "schedule"
        cron = "0 2 * * *"
      }
    }
  }

  assert {
    condition     = startswith(output.internal_service_uri, "https://bridge-serverless-runtime-shims-123456789012.us-central1.run.app") && startswith(google_pubsub_subscription.push["sqs_orders"].push_config[0].push_endpoint, "https://bridge-serverless-runtime-shims-123456789012.us-central1.run.app") && startswith(google_cloud_scheduler_job.cron["nightly"].http_target[0].uri, "https://bridge-serverless-runtime-shims-123456789012.us-central1.run.app")
    error_message = "Expected explicit numeric project_number in internal_service_uri, Pub/Sub push_endpoint, and Scheduler target URL."
  }
}

run "reject_passthrough_with_cloud_run_internal" {
  command = plan

  variables {
    workload_sa_email   = "app@demo-serverless-proj.iam.gserviceaccount.com"
    deployment_topology = "cloud_run_internal"
    auth_mode           = "WORKLOAD_PASSTHROUGH"
    vpc_network_id      = "projects/demo-serverless-proj/global/networks/default"
  }

  expect_failures = [
    var.auth_mode,
  ]
}

run "reject_pubsub_push_ack_deadline_below_timeout_plus_10" {
  command = plan

  variables {
    timeout_seconds = 300
    triggers = {
      bad_push = {
        type                 = "pubsub_push"
        topic_name           = "orders"
        ack_deadline_seconds = 305
      }
    }
  }

  expect_failures = [
    var.triggers,
  ]
}

run "reject_pubsub_push_timeout_above_580" {
  command = plan

  variables {
    timeout_seconds = 600
    triggers = {
      bad_push_timeout = {
        type                 = "pubsub_push"
        topic_name           = "orders"
        ack_deadline_seconds = 600
      }
    }
  }

  expect_failures = [
    var.triggers,
  ]
}

run "reject_pubsub_push_null_ack_deadline" {
  command = plan

  variables {
    timeout_seconds = 300
    triggers = {
      missing_ack = {
        type       = "pubsub_push"
        topic_name = "orders"
      }
    }
  }

  expect_failures = [
    var.triggers,
  ]
}

run "reject_missing_target_uri_in_sidecar_spec" {
  command = plan

  variables {
    deployment_topology = "sidecar_spec"
    timeout_seconds     = 60
    triggers = {
      orders = {
        type                 = "pubsub_push"
        topic_name           = "orders"
        ack_deadline_seconds = 70
      }
    }
  }

  expect_failures = [var.triggers]
}

run "reject_loopback_target_uri_in_sidecar_spec" {
  command = plan

  variables {
    deployment_topology = "sidecar_spec"
    timeout_seconds     = 60
    triggers = {
      orders = {
        type                 = "pubsub_push"
        topic_name           = "orders"
        ack_deadline_seconds = 70
        target_uri           = "http://127.0.0.1:8080/orders"
      }
    }
  }

  expect_failures = [var.triggers]
}

run "dlq_service_agent_iam_opt_in" {
  command = plan

  variables {
    deployment_topology          = "sidecar_spec"
    timeout_seconds              = 60
    enable_dlq_service_agent_iam = true
    project_number               = "123456789012"
    triggers = {
      orders = {
        type                 = "pubsub_push"
        topic_name           = "orders"
        ack_deadline_seconds = 70
        dead_letter_topic    = "projects/demo-serverless-proj/topics/orders-dlq"
        target_uri           = "https://shim.example.com/orders"
      }
    }
  }

  assert {
    condition     = google_pubsub_topic_iam_member.dlq_service_agent_publisher["projects/demo-serverless-proj/topics/orders-dlq"].member == "serviceAccount:service-123456789012@gcp-sa-pubsub.iam.gserviceaccount.com"
    error_message = "Expected Pub/Sub service agent DLQ publisher grant."
  }

  assert {
    condition     = google_pubsub_subscription_iam_member.dlq_service_agent_subscriber["orders"].member == "serviceAccount:service-123456789012@gcp-sa-pubsub.iam.gserviceaccount.com"
    error_message = "Expected Pub/Sub service agent DLQ subscriber grant."
  }
}

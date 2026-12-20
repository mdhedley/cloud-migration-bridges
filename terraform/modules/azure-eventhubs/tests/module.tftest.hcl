mock_provider "google" {
  mock_resource "google_logging_project_sink" {
    defaults = {
      writer_identity = "serviceAccount:service-123456789012@gcp-sa-logging.iam.gserviceaccount.com"
    }
  }
}

variables {
  project_id = "demo-eventhubs-proj"
  region     = "us-central1"
}

run "empty_defaults_canonical_port_and_amqp_5673" {
  command = apply

  assert {
    condition     = output.app_env_vars["AZURE_EVENTHUBS_ENDPOINT"] == "http://127.0.0.1:8088"
    error_message = "Expected default AZURE_EVENTHUBS_ENDPOINT on canonical port 8088."
  }

  assert {
    condition     = output.app_env_vars["EVENTHUB_FULLY_QUALIFIED_NAMESPACE"] == "http://127.0.0.1:8088"
    error_message = "Expected EVENTHUB_FULLY_QUALIFIED_NAMESPACE wired to http://127.0.0.1:8088."
  }

  assert {
    condition     = output.bridge_env_vars["AMQP_TCP_ADDR"] == "127.0.0.1:5673"
    error_message = "Expected AMQP_TCP_ADDR wired to 127.0.0.1:5673."
  }

  assert {
    condition     = output.cloud_run_sidecar_container != null && output.cloud_run_sidecar_container.resources.cpu_idle == false && output.cloud_run_sidecar_container.ports.container_port == 8088
    error_message = "Expected sidecar container on port 8088 with cpu_idle = false."
  }

  assert {
    condition     = length(output.k8s_native_sidecar_spec.ports) == 2 && output.k8s_native_sidecar_spec.ports[0].containerPort == 8088 && output.k8s_native_sidecar_spec.ports[1].name == "amqp" && output.k8s_native_sidecar_spec.ports[1].containerPort == 5673
    error_message = "Expected K8s native sidecar exposing HTTP 8088 and AMQP 5673."
  }

  assert {
    condition     = output.pubsub_seek_role_name != null
    error_message = "Expected custom Pub/Sub Seek IAM role from _shared."
  }

  assert {
    condition     = length(google_pubsub_topic.hub) == 0 && length(google_pubsub_subscription.partition) == 0
    error_message = "Expected zero Event Hub resources when event_hubs defaults to empty."
  }
}

run "hubs_partition_subscriptions_seek_and_capture" {
  command = plan

  variables {
    workload_sa_email       = "eh-app@demo-eventhubs-proj.iam.gserviceaccount.com"
    enable_capture_gcs      = true
    capture_gcs_bucket      = "eh-capture-archive"
    enable_capture_bigquery = true
    capture_bigquery_table  = "demo-eventhubs-proj:telemetry.events"
    event_hubs = [
      {
        name            = "telemetry.ingest"
        partition_count = 4
        retention_hours = 48
        consumer_groups = ["$Default", "analytics", "$Custom"]
      }
    ]
  }

  assert {
    condition     = google_pubsub_topic.hub["telemetry.ingest"].name == "eh-telemetry-ingest"
    error_message = "Expected Pub/Sub topic name eh-telemetry-ingest."
  }

  assert {
    condition     = length(google_pubsub_subscription.partition) == 12
    error_message = "Expected 4 partitions x 3 consumer groups = 12 ordered subscriptions."
  }

  assert {
    condition     = google_pubsub_subscription.partition["telemetry.ingest:analytics:2"].name == "eh-telemetry-ingest-cg-analytics-p2" && google_pubsub_subscription.partition["telemetry.ingest:analytics:2"].enable_message_ordering == true && google_pubsub_subscription.partition["telemetry.ingest:analytics:2"].retain_acked_messages == true && google_pubsub_subscription.partition["telemetry.ingest:analytics:2"].filter == "attributes._eh_part = \"2\"" && google_pubsub_subscription.partition["telemetry.ingest:analytics:2"].message_retention_duration == "172800s"
    error_message = "Expected ordered, retained, partition-filtered Pub/Sub subscription for analytics partition 2."
  }

  assert {
    condition     = google_pubsub_subscription.partition["telemetry.ingest:$Default:0"].name == "eh-telemetry-ingest-cg-default-p0"
    error_message = "Expected $Default consumer group normalized to 'default'."
  }

  assert {
    condition     = google_pubsub_subscription.partition["telemetry.ingest:$Custom:0"].name == "eh-telemetry-ingest-cg-custom-p0"
    error_message = "Expected $Custom consumer group normalized to 'custom' with '-cg-' segment."
  }

  assert {
    condition     = length(google_pubsub_subscription.capture_gcs) == 1 && length(google_pubsub_subscription.capture_bigquery) == 1
    error_message = "Expected optional GCS and BigQuery capture subscriptions."
  }

  assert {
    condition     = length(google_pubsub_topic_iam_member.hub_publisher) == 1 && length(google_pubsub_subscription_iam_member.partition_subscriber) == 12
    error_message = "Expected publisher and subscriber IAM bindings for workload_sa_email."
  }
}

run "resources_only_and_cloud_run_internal_topologies" {
  command = plan

  variables {
    deployment_topology = "resources_only"
    schema_mode         = "STRICT_ENVELOPE"
  }

  assert {
    condition     = output.app_env_vars["GCP_PROJECT_ID"] == "demo-eventhubs-proj" && output.app_env_vars["SCHEMA_MODE"] == "STRICT_ENVELOPE" && output.cloud_run_sidecar_container == null && output.k8s_native_sidecar_spec == null
    error_message = "Expected Stage 2/3 GCP config and null sidecars under resources_only."
  }
}

run "cloud_run_internal_forbids_workload_passthrough" {
  command = plan

  variables {
    workload_sa_email   = "app@demo-eventhubs-proj.iam.gserviceaccount.com"
    deployment_topology = "cloud_run_internal"
    auth_mode           = "WORKLOAD_PASSTHROUGH"
    vpc_network_id      = "projects/demo-eventhubs-proj/global/networks/default"
  }

  expect_failures = [var.auth_mode]
}

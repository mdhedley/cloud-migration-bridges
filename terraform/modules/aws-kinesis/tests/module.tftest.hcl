mock_provider "google" {
  mock_resource "google_logging_project_sink" {
    defaults = {
      writer_identity = "serviceAccount:service-123456789012@gcp-sa-logging.iam.gserviceaccount.com"
    }
  }
}

variables {
  project_id = "demo-kinesis-proj"
  region     = "us-central1"
}

run "empty_defaults_canonical_port_and_h2c" {
  command = apply

  assert {
    condition     = output.app_env_vars["AWS_ENDPOINT_URL_KINESIS"] == "http://127.0.0.1:8087"
    error_message = "Expected default AWS_ENDPOINT_URL_KINESIS on canonical port 8087."
  }

  assert {
    condition     = output.app_env_vars["AWS_ENDPOINT_URL_CLOUDWATCH"] == "http://127.0.0.1:8087"
    error_message = "Expected default AWS_ENDPOINT_URL_CLOUDWATCH on canonical port 8087."
  }

  assert {
    condition     = output.app_env_vars["AWS_ENDPOINT_URL_STS"] == "http://127.0.0.1:8087"
    error_message = "Expected default AWS_ENDPOINT_URL_STS on canonical port 8087."
  }

  assert {
    condition     = output.cloud_run_sidecar_container != null && output.cloud_run_sidecar_container.resources.cpu_idle == false && output.cloud_run_sidecar_container.ports.name == "h2c" && output.cloud_run_sidecar_container.ports.container_port == 8087
    error_message = "Expected h2c port 8087 sidecar with cpu_idle = false."
  }

  assert {
    condition     = output.k8s_native_sidecar_spec != null && output.internal_service_uri == null
    error_message = "Expected K8s native sidecar spec and null internal_service_uri for sidecar_spec."
  }

  assert {
    condition     = output.pubsub_seek_role_name != null
    error_message = "Expected custom Pub/Sub Seek IAM role from _shared."
  }

  assert {
    condition     = length(google_pubsub_topic.stream) == 0 && length(google_pubsub_subscription.shard) == 0
    error_message = "Expected zero Pub/Sub stream/shard resources with empty streams default."
  }
}

run "streams_shard_subscriptions_seek_and_iam" {
  command = plan

  variables {
    workload_sa_email            = "kinesis-app@demo-kinesis-proj.iam.gserviceaccount.com"
    enable_cloud_monitoring_sink = true
    streams = [
      {
        name                = "orders.events"
        virtual_shard_count = 4
        retention_hours     = 48
        efo_consumers       = ["default", "analytics"]
      }
    ]
  }

  assert {
    condition     = google_pubsub_topic.stream["orders.events"].name == "kin-orders-events"
    error_message = "Expected Pub/Sub topic name kin-orders-events."
  }

  assert {
    condition     = length(google_pubsub_subscription.shard) == 8
    error_message = "Expected 4 shards x 2 consumers = 8 ordered shard subscriptions."
  }

  assert {
    condition     = google_pubsub_subscription.shard["orders.events:analytics:2"].enable_message_ordering == true && google_pubsub_subscription.shard["orders.events:analytics:2"].retain_acked_messages == true && google_pubsub_subscription.shard["orders.events:analytics:2"].message_retention_duration == "172800s"
    error_message = "Expected ordered, retained shard subscription with 48h (172800s) retention."
  }

  assert {
    condition     = google_pubsub_subscription.shard["orders.events:analytics:2"].filter == "attributes._kin_shard = \"shardId-000000000002\""
    error_message = "Expected Pub/Sub attribute filter on _kin_shard."
  }

  assert {
    condition     = length(google_pubsub_topic_iam_member.stream_publisher) == 1 && length(google_pubsub_subscription_iam_member.shard_subscriber) == 8 && length(google_project_iam_member.cloud_monitoring_metric_writer) == 1
    error_message = "Expected publisher, subscriber, and metricWriter IAM bindings for workload_sa_email."
  }
}

run "resources_only_and_cloud_run_internal_topologies" {
  command = plan

  variables {
    deployment_topology = "resources_only"
    schema_mode         = "STRICT_ENVELOPE"
  }

  assert {
    condition     = output.cloud_run_sidecar_container == null && output.k8s_native_sidecar_spec == null && output.stage2_sdk_config.schema_mode == "STRICT_ENVELOPE"
    error_message = "Expected null sidecar specs and STRICT_ENVELOPE stage2_sdk_config under resources_only."
  }
}

run "cloud_run_internal_rejects_workload_passthrough" {
  command = plan

  variables {
    workload_sa_email   = "app@demo-kinesis-proj.iam.gserviceaccount.com"
    deployment_topology = "cloud_run_internal"
    auth_mode           = "WORKLOAD_PASSTHROUGH"
    vpc_network_id      = "projects/demo-kinesis-proj/global/networks/default"
  }

  expect_failures = [
    var.auth_mode,
  ]
}

run "streams_rejects_empty_efo_consumers" {
  command = plan

  variables {
    streams = [
      {
        name          = "orders.events"
        efo_consumers = []
      }
    ]
  }

  expect_failures = [
    var.streams,
  ]
}

run "streams_rejects_blank_efo_consumer_name" {
  command = plan

  variables {
    streams = [
      {
        name          = "orders.events"
        efo_consumers = [""]
      }
    ]
  }

  expect_failures = [
    var.streams,
  ]
}

run "streams_rejects_invalid_efo_consumer_chars" {
  command = plan

  variables {
    streams = [
      {
        name          = "orders.events"
        efo_consumers = ["bad consumer/1"]
      }
    ]
  }

  expect_failures = [
    var.streams,
  ]
}

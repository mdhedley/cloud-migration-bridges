mock_provider "google" {
  mock_resource "google_logging_project_sink" {
    defaults = {
      writer_identity = "serviceAccount:service-123456789012@gcp-sa-logging.iam.gserviceaccount.com"
    }
  }
}

variables {
  project_id        = "test-proj-01"
  region            = "us-central1"
  name_prefix       = "orders"
  backend_profile   = "firestore-native"
  workload_sa_email = "bridge-sa@test-proj-01.iam.gserviceaccount.com"
}

run "sidecar_spec_default_aws_dynamodb" {
  command = plan

  variables {
    deployment_topology = "sidecar_spec"
    bridge_slug         = "aws-dynamodb"
    app_env_var_keys    = ["AWS_ENDPOINT_URL_DYNAMODB", "AWS_ENDPOINT_URL_DYNAMODB", "AWS_ENDPOINT_URL_STS"]
  }

  assert {
    condition     = output.cloud_run_sidecar_container != null
    error_message = "cloud_run_sidecar_container must be non-null in sidecar_spec topology."
  }

  assert {
    condition     = output.k8s_native_sidecar_spec != null
    error_message = "k8s_native_sidecar_spec must be non-null in sidecar_spec topology."
  }

  assert {
    condition     = output.internal_service_uri == null && output.cloud_run_service_uri == null
    error_message = "internal_service_uri and cloud_run_service_uri must be null in sidecar_spec topology."
  }

  assert {
    condition     = length(google_cloud_run_v2_service.internal) == 0
    error_message = "sidecar_spec must not provision a standalone google_cloud_run_v2_service."
  }

  assert {
    condition     = output.cloud_run_sidecar_container.ports.container_port == 8081
    error_message = "aws-dynamodb must resolve D-5 default port 8081."
  }

  assert {
    condition     = output.cloud_run_sidecar_container.resources.cpu_idle == true
    error_message = "Non-streaming bridge aws-dynamodb must default to cpu_idle = true."
  }

  assert {
    condition     = output.cloud_run_sidecar_container.startup_probe.http_get.path == "/healthz/ready" && output.cloud_run_sidecar_container.liveness_probe.http_get.path == "/healthz/live"
    error_message = "Cloud Run sidecar probes must target /healthz/ready and /healthz/live."
  }

  assert {
    condition     = output.k8s_native_sidecar_spec.restartPolicy == "Always"
    error_message = "GKE 1.29+ native sidecar must set restartPolicy = Always."
  }

  assert {
    condition     = output.k8s_native_sidecar_spec.securityContext.runAsNonRoot == true && output.k8s_native_sidecar_spec.securityContext.runAsUser == 65532 && output.k8s_native_sidecar_spec.securityContext.runAsGroup == 65532 && output.k8s_native_sidecar_spec.securityContext.readOnlyRootFilesystem == true && output.k8s_native_sidecar_spec.securityContext.allowPrivilegeEscalation == false && output.k8s_native_sidecar_spec.securityContext.capabilities.drop == ["ALL"] && output.k8s_native_sidecar_spec.securityContext.seccompProfile.type == "RuntimeDefault"
    error_message = "GKE native sidecar must enforce hardened distroless securityContext."
  }

  assert {
    condition     = output.bridge_env_vars["BRIDGE_LISTEN_ADDR"] == "127.0.0.1:8081" && output.bridge_env_vars["BRIDGE_ALLOW_NON_LOOPBACK_PASSTHROUGH"] == "false"
    error_message = "sidecar_spec must bind strictly to 127.0.0.1:8081 with non-loopback passthrough disabled."
  }

  assert {
    condition     = output.app_env_vars["AWS_ENDPOINT_URL_DYNAMODB"] == "http://127.0.0.1:8081" && output.app_env_vars["AWS_ENDPOINT_URL_STS"] == "http://127.0.0.1:8081"
    error_message = "app_env_vars must map AWS_ENDPOINT_URL_* keys to loopback bridge endpoint."
  }

  assert {
    condition     = !contains(keys(output.app_env_vars), "AWS_ACCESS_KEY_ID")
    error_message = "FEDERATED_PRINCIPAL must never emit synthetic AWS_ACCESS_KEY_ID placeholders."
  }

  assert {
    condition     = output.app_container_depends_on == tolist(["bridge-aws-dynamodb"])
    error_message = "sidecar_spec must export app_container_depends_on containing the sidecar container name."
  }

  assert {
    condition     = output.cloud_run_sidecar_container.startup_probe.period_seconds == 1 && output.cloud_run_sidecar_container.startup_probe.initial_delay_seconds == 0 && output.cloud_run_sidecar_container.startup_probe.failure_threshold == 30
    error_message = "Cloud Run sidecar startup_probe must poll every 1s with initial_delay_seconds=0 and failure_threshold=30."
  }

  assert {
    condition     = output.k8s_native_sidecar_spec.startupProbe.periodSeconds == 1 && output.k8s_native_sidecar_spec.startupProbe.initialDelaySeconds == 0 && output.k8s_native_sidecar_spec.startupProbe.failureThreshold == 30
    error_message = "GKE native sidecar startupProbe must poll every 1s with initialDelaySeconds=0 and failureThreshold=30."
  }

  assert {
    condition     = output.k8s_termination_grace_period_seconds == 30
    error_message = "sidecar_spec must default k8s_termination_grace_period_seconds to 30."
  }

  assert {
    condition     = output.bridge_env_vars["BRIDGE_SHUTDOWN_DRAIN_DELAY"] == "5s" && output.bridge_env_vars["BRIDGE_SHUTDOWN_TIMEOUT"] == "25s"
    error_message = "sidecar_spec must default BRIDGE_SHUTDOWN_DRAIN_DELAY to 5s and BRIDGE_SHUTDOWN_TIMEOUT to 25s."
  }
}

run "sidecar_spec_streaming_bridge_cpu_idle_false" {
  command = plan

  variables {
    deployment_topology = "sidecar_spec"
    bridge_slug         = "azure-servicebus-queues"
    source_cloud        = "azure"
    backend_profile     = "cloud-pubsub"
    amqp_tcp_port       = 5672
  }

  assert {
    condition     = output.cloud_run_sidecar_container.ports.container_port == 8084
    error_message = "azure-servicebus-queues must default to D-5 port 8084."
  }

  assert {
    condition     = output.cloud_run_sidecar_container.resources.cpu_idle == false
    error_message = "Streaming/lease bridge azure-servicebus-queues must automatically set cpu_idle = false."
  }

  assert {
    condition     = length(output.k8s_native_sidecar_spec.ports) == 2 && output.k8s_native_sidecar_spec.ports[1].name == "amqp" && output.k8s_native_sidecar_spec.ports[1].containerPort == 5672
    error_message = "GKE native sidecar must expose secondary AMQP port 5672 when amqp_tcp_port is set."
  }

  assert {
    condition     = output.bridge_env_vars["AMQP_TCP_ADDR"] == "127.0.0.1:5672"
    error_message = "sidecar_spec must wire AMQP_TCP_ADDR to 127.0.0.1:5672."
  }
}

run "sidecar_spec_custom_port_digest_and_security_precedence" {
  command = plan

  variables {
    deployment_topology = "sidecar_spec"
    bridge_slug         = "aws-s3-advanced"
    bridge_image_tag    = "@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    listen_port         = 18090
    extra_env_vars = {
      GCS_BUCKET_PREFIX                     = "prod-"
      BRIDGE_ALLOW_NON_LOOPBACK_PASSTHROUGH = "true"
      AUTH_MODE                             = "WORKLOAD_PASSTHROUGH"
      AUTO_PROVISION_DEV                    = "true"
    }
    app_endpoint_env_vars = {
      AWS_ENDPOINT_URL_S3 = "__BRIDGE_ENDPOINT__"
    }
  }

  assert {
    condition     = output.cloud_run_sidecar_container.image == "ghcr.io/mdhedley/cloud-migration-bridges/aws-s3-advanced@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    error_message = "OCI @sha256 digest tags must format without an extra colon."
  }

  assert {
    condition     = output.bridge_env_vars["GCS_BUCKET_PREFIX"] == "prod-"
    error_message = "Caller extra_env_vars must be preserved."
  }

  assert {
    condition     = output.bridge_env_vars["BRIDGE_ALLOW_NON_LOOPBACK_PASSTHROUGH"] == "false" && output.bridge_env_vars["AUTH_MODE"] == "FEDERATED_PRINCIPAL" && output.bridge_env_vars["AUTO_PROVISION_DEV"] == "false"
    error_message = "Core security guardrails must always take precedence over extra_env_vars."
  }

  assert {
    condition     = output.bridge_env_vars["BRIDGE_LISTEN_ADDR"] == "127.0.0.1:18090" && output.app_env_vars["AWS_ENDPOINT_URL_S3"] == "http://127.0.0.1:18090"
    error_message = "Custom listen_port must propagate to BRIDGE_LISTEN_ADDR and __BRIDGE_ENDPOINT__ substitution."
  }
}

run "cloud_run_internal_with_vpc_plan" {
  command = plan

  variables {
    deployment_topology = "cloud_run_internal"
    auth_mode           = "FEDERATED_PRINCIPAL"
    vpc_network_id      = "projects/test-proj-01/global/networks/prod-vpc"
    bridge_slug         = "aws-dynamodb"
    app_env_var_keys    = ["AWS_ENDPOINT_URL_DYNAMODB"]
    project_number      = "123456789012"
  }

  assert {
    condition     = output.cloud_run_sidecar_container == null && output.k8s_native_sidecar_spec == null
    error_message = "cloud_run_internal must return null sidecar specs."
  }

  assert {
    condition     = output.internal_service_uri != null && startswith(output.internal_service_uri, "https://orders-aws-dynamodb-123456789012.us-central1.run.app") && !strcontains(output.internal_service_uri, "test-proj-01")
    error_message = "cloud_run_internal must use numeric project_number (not project_id) in internal_service_uri."
  }

  assert {
    condition     = length(google_cloud_run_v2_service.internal) == 1
    error_message = "cloud_run_internal must provision exactly one google_cloud_run_v2_service."
  }

  assert {
    condition     = google_cloud_run_v2_service.internal[0].ingress == "INGRESS_TRAFFIC_INTERNAL_ONLY"
    error_message = "Standalone internal Cloud Run service must enforce INGRESS_TRAFFIC_INTERNAL_ONLY."
  }

  assert {
    condition     = output.bridge_env_vars["BRIDGE_LISTEN_ADDR"] == "0.0.0.0:8081"
    error_message = "cloud_run_internal must bind container listener to 0.0.0.0:<port>."
  }

  assert {
    condition     = output.app_env_vars["AWS_ENDPOINT_URL_DYNAMODB"] == output.internal_service_uri
    error_message = "app_env_vars must point to internal_service_uri in cloud_run_internal topology."
  }

  assert {
    condition     = length(output.app_container_depends_on) == 0 && output.k8s_termination_grace_period_seconds == null
    error_message = "cloud_run_internal must return empty app_container_depends_on and null k8s_termination_grace_period_seconds."
  }

  assert {
    condition     = output.bridge_env_vars["BRIDGE_SHUTDOWN_DRAIN_DELAY"] == "3s" && output.bridge_env_vars["BRIDGE_SHUTDOWN_TIMEOUT"] == "25s"
    error_message = "cloud_run_internal must default BRIDGE_SHUTDOWN_DRAIN_DELAY to 3s and BRIDGE_SHUTDOWN_TIMEOUT to 25s."
  }

  assert {
    condition     = google_cloud_run_v2_service.internal[0].template[0].containers[0].startup_probe[0].period_seconds == 1 && google_cloud_run_v2_service.internal[0].template[0].containers[0].startup_probe[0].failure_threshold == 30
    error_message = "cloud_run_internal startup_probe must poll every 1s with failure_threshold=30."
  }
}

run "cloud_run_internal_with_vpc_apply" {
  command = apply

  override_data {
    target = data.google_project.current[0]
    values = {
      number = "987654321098"
    }
  }

  variables {
    deployment_topology = "cloud_run_internal"
    auth_mode           = "FEDERATED_PRINCIPAL"
    vpc_network_id      = "projects/test-proj-01/global/networks/prod-vpc"
    bridge_slug         = "aws-dynamodb"
  }

  assert {
    condition     = output.internal_service_uri == "https://orders-aws-dynamodb-987654321098.us-central1.run.app" && output.cloud_run_service_uri != null && length(output.cloud_run_service_uri) > 0
    error_message = "Apply without project_number must resolve numeric project number via data.google_project.current."
  }

  assert {
    condition     = contains(keys(output.gcp_resource_ids), "internal_cloud_run_service") && contains(keys(output.gcp_resource_ids), "internal_cloud_run_uri")
    error_message = "gcp_resource_ids must export internal Cloud Run service identifiers."
  }
}

run "reject_non_numeric_project_number" {
  command = plan

  variables {
    deployment_topology = "cloud_run_internal"
    auth_mode           = "FEDERATED_PRINCIPAL"
    vpc_network_id      = "projects/test-proj-01/global/networks/prod-vpc"
    bridge_slug         = "aws-dynamodb"
    project_number      = "not-a-number"
  }

  expect_failures = [var.project_number]
}

run "cloud_run_internal_all_traffic_http2_and_concurrency" {
  command = plan

  variables {
    deployment_topology       = "cloud_run_internal"
    auth_mode                 = "VERIFIED_HMAC_MAPPING"
    vpc_network_id            = "projects/test-proj-01/global/networks/prod-vpc"
    vpc_subnetwork_id         = "projects/test-proj-01/regions/us-central1/subnetworks/bridge-subnet"
    vpc_egress                = "ALL_TRAFFIC"
    enable_http2              = true
    cloud_run_max_concurrency = 1
    min_instance_count        = 1
    max_instance_count        = 5
    bridge_slug               = "aws-kinesis"
    bridge_image_tag          = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
  }

  assert {
    condition     = google_cloud_run_v2_service.internal[0].template[0].vpc_access[0].egress == "ALL_TRAFFIC"
    error_message = "vpc_egress override must propagate to Cloud Run vpc_access."
  }

  assert {
    condition     = google_cloud_run_v2_service.internal[0].template[0].max_instance_request_concurrency == 1
    error_message = "cloud_run_max_concurrency override must propagate to Cloud Run template."
  }

  assert {
    condition     = google_cloud_run_v2_service.internal[0].template[0].scaling[0].min_instance_count == 1 && google_cloud_run_v2_service.internal[0].template[0].scaling[0].max_instance_count == 5
    error_message = "min_instance_count and max_instance_count must propagate to Cloud Run scaling."
  }

  assert {
    condition     = google_cloud_run_v2_service.internal[0].template[0].containers[0].ports[0].name == "h2c" && google_cloud_run_v2_service.internal[0].template[0].containers[0].resources[0].cpu_idle == false
    error_message = "enable_http2 must set h2c port and aws-kinesis must keep cpu_idle = false."
  }

  assert {
    condition     = google_cloud_run_v2_service.internal[0].template[0].containers[0].image == "ghcr.io/mdhedley/cloud-migration-bridges/aws-kinesis@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    error_message = "sha256:<64-hex> digest must format cleanly with a single @ separator."
  }
}

run "resources_only_stage2_migration" {
  command = plan

  variables {
    deployment_topology = "resources_only"
    backend_profile     = "cloud-spanner"
    bridge_slug         = "aws-dynamodb"
    app_env_var_keys    = ["AWS_ENDPOINT_URL_DYNAMODB"]
    gcp_resource_ids = {
      spanner_database = "projects/test-proj-01/instances/prod/databases/orders"
    }
    stage2_extra_config = {
      spanner_instance = "prod"
    }
  }

  assert {
    condition     = output.cloud_run_sidecar_container == null && output.k8s_native_sidecar_spec == null && output.internal_service_uri == null
    error_message = "resources_only must omit sidecar specs and internal_service_uri."
  }

  assert {
    condition     = length(google_cloud_run_v2_service.internal) == 0
    error_message = "resources_only must provision zero standalone Cloud Run services."
  }

  assert {
    condition     = output.stage2_sdk_config != null && output.stage2_sdk_config.backend_profile == "cloud-spanner" && output.stage2_sdk_config.gcp_resource_ids["spanner_database"] == "projects/test-proj-01/instances/prod/databases/orders" && output.stage2_sdk_config.extra["spanner_instance"] == "prod"
    error_message = "resources_only must expose complete plan-time-known stage2_sdk_config."
  }

  assert {
    condition     = output.app_env_vars["GCP_PROJECT_ID"] == "test-proj-01" && output.app_env_vars["SCHEMA_MODE"] == "BILINGUAL_NATIVE" && !contains(keys(output.app_env_vars), "AWS_ENDPOINT_URL_DYNAMODB")
    error_message = "resources_only app_env_vars must emit native GCP env vars and omit Stage 1 proxy overrides."
  }

  assert {
    condition     = length(output.app_container_depends_on) == 0 && output.k8s_termination_grace_period_seconds == null && output.bridge_env_vars["BRIDGE_SHUTDOWN_DRAIN_DELAY"] == "0s"
    error_message = "resources_only must return empty app_container_depends_on, null k8s_termination_grace_period_seconds, and 0s drain delay."
  }
}

run "null_fallback_for_non_nullable_defaulted_variables" {
  command = plan

  variables {
    name_prefix                          = null
    deployment_topology                  = null
    auth_mode                            = null
    audit_profile                        = null
    immutable_audit_retention_days       = null
    backend_profile                      = null
    schema_mode                          = null
    auto_provision_dev                   = null
    bridge_image_tag                     = null
    labels                               = null
    bridge_slug                          = null
    source_cloud                         = null
    bridge_image_registry                = null
    extra_env_vars                       = null
    app_env_var_keys                     = null
    app_endpoint_env_vars                = null
    extra_app_env_vars                   = null
    gcp_resource_ids                     = null
    stage2_extra_config                  = null
    enable_pubsub_seek_role              = null
    pubsub_seek_subscription_ids         = null
    allow_destructive_dev                = null
    audit_log_raw_keys                   = null
    audit_read_sample_rate               = null
    audit_log_bucket_location            = null
    enable_immutable_audit_sink          = null
    audit_config_services                = null
    enable_kms_sts_iam                   = null
    enable_audit_log_writer_iam          = null
    enable_pubsub_seek_subscription_iam  = null
    oidc_audiences                       = null
    direct_path_enabled                  = null
    vpc_egress                           = null
    deletion_protection                  = null
    enable_http2                         = null
    cloud_run_max_concurrency            = null
    min_instance_count                   = null
    max_instance_count                   = null
    sidecar_cpu_limit                    = null
    sidecar_memory_limit                 = null
    sidecar_startup_cpu_boost            = null
    k8s_cpu_request                      = null
    k8s_memory_request                   = null
    k8s_image_pull_policy                = null
    shutdown_timeout                     = null
    startup_probe_period_seconds         = null
    k8s_termination_grace_period_seconds = null
  }

  assert {
    condition     = output.cloud_run_sidecar_container != null && output.cloud_run_sidecar_container.image == "ghcr.io/mdhedley/cloud-migration-bridges/bridge-core:v0.5.1" && output.cloud_run_sidecar_container.resources.limits.cpu == "1000m"
    error_message = "Passing null to defaulted non-nullable variables must cleanly fall back to defaults without HCL crashes."
  }

  assert {
    condition     = output.bridge_env_vars["AUTH_MODE"] == "FEDERATED_PRINCIPAL" && output.bridge_env_vars["AUDIT_PROFILE"] == "mutations_and_denials" && output.bridge_env_vars["AUDIT_READ_SAMPLE_RATE"] == "0" && output.bridge_env_vars["AUTO_PROVISION_DEV"] == "false" && output.bridge_env_vars["ALLOW_DESTRUCTIVE_DEV"] == "false"
    error_message = "Null-defaulted security and audit variables must resolve to their safe production defaults."
  }

  assert {
    condition     = output.bridge_env_vars["BRIDGE_SHUTDOWN_DRAIN_DELAY"] == "5s" && output.bridge_env_vars["BRIDGE_SHUTDOWN_TIMEOUT"] == "25s" && output.k8s_termination_grace_period_seconds == 30 && output.cloud_run_sidecar_container.startup_probe.period_seconds == 1 && output.k8s_native_sidecar_spec.startupProbe.periodSeconds == 1
    error_message = "Null-defaulted F36 drain and startup probe variables must resolve cleanly to defaults."
  }

  assert {
    condition     = google_logging_project_bucket_config.bridge_audit[0].retention_days == 365 && google_logging_project_bucket_config.bridge_audit[0].location == "global" && length(google_project_iam_member.audit_log_writer) == 1
    error_message = "Null-defaulted audit retention, bucket location, and 3-state auto-detect audit_log_writer IAM must resolve cleanly."
  }
}

run "cloud_run_service_name_respects_49_char_limit_without_trailing_hyphen" {
  command = plan

  variables {
    deployment_topology = "cloud_run_internal"
    vpc_network_id      = "projects/test-proj-01/global/networks/prod-vpc"
    name_prefix         = "a123456789-123456789-1234567890"
    bridge_slug         = "serverless-runtime-shims"
    bridge_image_tag    = "v1.2.3@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
  }

  assert {
    condition     = length(google_cloud_run_v2_service.internal[0].name) <= 49 && !endswith(google_cloud_run_v2_service.internal[0].name, "-")
    error_message = "Cloud Run v2 service name must stay <= 49 characters and never end with a trailing hyphen."
  }

  assert {
    condition     = google_cloud_run_v2_service.internal[0].template[0].containers[0].image == "ghcr.io/mdhedley/cloud-migration-bridges/serverless-runtime-shims:v1.2.3@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
    error_message = "Pinned tag@sha256:<64-hex> combo must format cleanly as repo:tag@sha256:..."
  }
}

run "sidecar_spec_custom_shutdown_and_probe_overrides" {
  command = plan

  variables {
    deployment_topology                  = "sidecar_spec"
    bridge_slug                          = "aws-sqs-sns"
    shutdown_drain_delay                 = "8s"
    shutdown_timeout                     = "40s"
    startup_probe_period_seconds         = 2
    k8s_termination_grace_period_seconds = 45
  }

  assert {
    condition     = output.bridge_env_vars["BRIDGE_SHUTDOWN_DRAIN_DELAY"] == "8s" && output.bridge_env_vars["BRIDGE_SHUTDOWN_TIMEOUT"] == "40s"
    error_message = "Custom shutdown_drain_delay and shutdown_timeout overrides must propagate to bridge_env_vars."
  }

  assert {
    condition     = output.cloud_run_sidecar_container.startup_probe.period_seconds == 2 && output.k8s_native_sidecar_spec.startupProbe.periodSeconds == 2 && output.k8s_termination_grace_period_seconds == 45
    error_message = "Custom startup_probe_period_seconds and k8s_termination_grace_period_seconds overrides must propagate to specs and outputs."
  }
}

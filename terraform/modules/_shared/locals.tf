locals {
  # D-5 collision-free default sidecar ports across co-deployed pods
  default_bridge_ports = {
    "aws-dynamodb"             = 8081
    "azure-cosmos-nosql"       = 8082
    "aws-sqs-sns"              = 8083
    "azure-servicebus-queues"  = 8084
    "aws-eventbridge"          = 8085
    "azure-eventgrid"          = 8086
    "aws-kinesis"              = 8087
    "azure-eventhubs"          = 8088
    "azure-blob-storage"       = 8089
    "aws-s3-advanced"          = 8090
    "secrets-config-kms"       = 8091
    "genai-bedrock-aoai"       = 8092
    "workflows-stepfunctions"  = 8093
    "identity-cognito-entra"   = 8094
    "serverless-runtime-shims" = 8080
  }

  # Bridges holding background message lease renewals or persistent streaming connections
  # must keep CPU allocated between requests (cpu_idle = false).
  streaming_lease_bridges = toset([
    "aws-sqs-sns",
    "azure-servicebus-queues",
    "aws-kinesis",
    "azure-eventhubs",
  ])

  effective_listen_port = coalesce(var.listen_port, lookup(local.default_bridge_ports, var.bridge_slug, 8081))
  effective_cpu_idle    = coalesce(var.sidecar_cpu_idle, !contains(local.streaming_lease_bridges, var.bridge_slug))
  cloud_run_port_name   = var.enable_http2 ? "h2c" : "http1"

  # F36 graceful SIGTERM drain & startup ordering defaults
  effective_shutdown_drain_delay = (
    var.shutdown_drain_delay != null
    ? var.shutdown_drain_delay
    : var.deployment_topology == "sidecar_spec"
    ? "5s"
    : var.deployment_topology == "cloud_run_internal"
    ? "3s"
    : "0s"
  )
  effective_shutdown_timeout             = var.shutdown_timeout
  effective_startup_probe_period_seconds = var.startup_probe_period_seconds

  # Security invariant: sidecar_spec binds strictly to loopback 127.0.0.1;
  # cloud_run_internal binds to 0.0.0.0 where WORKLOAD_PASSTHROUGH is forbidden.
  bridge_listen_addr = (
    var.deployment_topology == "cloud_run_internal"
    ? "0.0.0.0:${local.effective_listen_port}"
    : "127.0.0.1:${local.effective_listen_port}"
  )

  # Deterministic, RFC-1123 compliant names for Cloud Run (<=49 char v2 limit), containers, audit buckets, and IAM roles
  sanitized_bridge_slug    = trim(substr(replace(lower(var.bridge_slug), "/[^a-z0-9-]/", "-"), 0, 41), "-")
  service_name             = trim(substr("${var.name_prefix}-${local.sanitized_bridge_slug}", 0, 49), "-")
  container_name           = trim(substr("bridge-${local.sanitized_bridge_slug}", 0, 63), "-")
  app_container_depends_on = var.deployment_topology == "sidecar_spec" ? [local.container_name] : []

  # OCI distroless image reference (supports pinned tags, @sha256: / sha256: digests, and tag@sha256: digests)
  trimmed_image_tag = trimspace(var.bridge_image_tag)
  bridge_image = (
    startswith(local.trimmed_image_tag, "@sha256:")
    ? "${var.bridge_image_registry}/${local.sanitized_bridge_slug}${local.trimmed_image_tag}"
    : startswith(local.trimmed_image_tag, "sha256:")
    ? "${var.bridge_image_registry}/${local.sanitized_bridge_slug}@${local.trimmed_image_tag}"
    : "${var.bridge_image_registry}/${local.sanitized_bridge_slug}:${local.trimmed_image_tag}"
  )

  # FinOps & governance labels (4 managed keys + up to 60 user keys <= 64 GCP label limit)
  managed_labels = {
    "managed-by"          = "cloud-migration-bridges"
    "bridge-slug"         = local.sanitized_bridge_slug
    "deployment-topology" = replace(var.deployment_topology, "_", "-")
    "audit-profile"       = replace(var.audit_profile, "_", "-")
  }
  effective_labels = merge(var.labels, local.managed_labels)

  # Workforce Identity principalSet helper for resource-level IAM bindings in child modules
  workforce_principal_set = (
    var.workforce_identity_pool_id != null
    ? "principalSet://iam.googleapis.com/${trim(trimprefix(trimspace(var.workforce_identity_pool_id), "//iam.googleapis.com/"), "/")}/*"
    : null
  )

  # Audit bucket/sink naming (GCP forbids user-created bucket IDs starting with "_")
  create_audit_sink = var.enable_immutable_audit_sink && var.audit_profile != "minimal"
  audit_bucket_id   = trim(substr("bridge-audit-${local.service_name}", 0, 100), "-")
  audit_sink_name   = trim(substr("${local.service_name}-audit-sink", 0, 100), "-")

  # Custom Pub/Sub Seek IAM role ID (GCP role_id allows [a-zA-Z0-9_.], no hyphens)
  pubsub_seek_role_id = coalesce(
    var.pubsub_seek_role_id,
    substr(replace("${var.name_prefix}_${var.bridge_slug}_pubsub_seek", "/[^a-zA-Z0-9_.]/", "_"), 0, 64),
  )

  # Numeric GCP project number required for Cloud Run v2 deterministic URLs
  effective_project_number = (
    var.deployment_topology == "cloud_run_internal"
    ? (var.project_number != null ? var.project_number : data.google_project.current[0].number)
    : null
  )

  # Plan-time-known internal service URI for cloud_run_internal topology
  # (live GCP-assigned Cloud Run URI is also exposed via output.cloud_run_service_uri)
  planned_internal_service_uri = (
    var.deployment_topology == "cloud_run_internal"
    ? "https://${google_cloud_run_v2_service.internal[0].name}-${local.effective_project_number}.${var.region}.run.app"
    : null
  )

  # Effective Stage 1 bridge endpoint URL (null in resources_only)
  bridge_endpoint_url = (
    var.deployment_topology == "sidecar_spec"
    ? "http://127.0.0.1:${local.effective_listen_port}"
    : var.deployment_topology == "cloud_run_internal"
    ? local.planned_internal_service_uri
    : null
  )

  # Application environment variables resolved per topology
  app_key_endpoint_env = (
    local.bridge_endpoint_url != null
    ? { for k in distinct(var.app_env_var_keys) : k => local.bridge_endpoint_url }
    : {}
  )

  app_templated_endpoint_env = (
    local.bridge_endpoint_url != null
    ? {
      for k, v in var.app_endpoint_env_vars :
      k => replace(v, "__BRIDGE_ENDPOINT__", local.bridge_endpoint_url)
    }
    : {}
  )

  # Synthetic loopback credentials ONLY for sidecar_spec + WORKLOAD_PASSTHROUGH on AWS/multi-cloud
  passthrough_loopback_env = (
    var.deployment_topology == "sidecar_spec" && var.auth_mode == "WORKLOAD_PASSTHROUGH" && var.source_cloud != "azure"
    ? {
      AWS_ACCESS_KEY_ID     = "gcp-bridge"
      AWS_SECRET_ACCESS_KEY = "gcp-bridge"
      AWS_DEFAULT_REGION    = "us-east-1"
    }
    : {}
  )

  resources_only_app_env = merge(
    {
      GCP_PROJECT_ID  = var.project_id
      GCP_REGION      = var.region
      BACKEND_PROFILE = var.backend_profile
      SCHEMA_MODE     = var.schema_mode
      AUDIT_PROFILE   = var.audit_profile
    },
    var.workforce_identity_pool_id != null ? { WORKFORCE_IDENTITY_POOL_ID = var.workforce_identity_pool_id } : {},
    var.workload_identity_pool_id != null ? { WORKLOAD_IDENTITY_POOL_ID = var.workload_identity_pool_id } : {},
    var.oidc_jwks_uri != null ? { OIDC_JWKS_URI = var.oidc_jwks_uri } : {},
    var.oidc_issuer != null ? { OIDC_ISSUER = var.oidc_issuer } : {},
  )

  app_env_vars = (
    var.deployment_topology == "resources_only"
    ? merge(local.resources_only_app_env, var.extra_app_env_vars)
    : merge(
      local.passthrough_loopback_env,
      local.app_key_endpoint_env,
      local.app_templated_endpoint_env,
      var.extra_app_env_vars,
    )
  )

  # Cloud Run v2 multi-container sidecar container specification
  cloud_run_sidecar_container = var.deployment_topology == "sidecar_spec" ? {
    name  = local.container_name
    image = local.bridge_image
    ports = {
      name           = local.cloud_run_port_name
      container_port = local.effective_listen_port
    }
    env = local.bridge_container_env_list
    resources = {
      limits = {
        cpu    = var.sidecar_cpu_limit
        memory = var.sidecar_memory_limit
      }
      cpu_idle          = local.effective_cpu_idle
      startup_cpu_boost = var.sidecar_startup_cpu_boost
    }
    startup_probe = {
      initial_delay_seconds = 0
      timeout_seconds       = 2
      period_seconds        = local.effective_startup_probe_period_seconds
      failure_threshold     = 30
      http_get = {
        path = "/healthz/ready"
        port = local.effective_listen_port
      }
    }
    liveness_probe = {
      initial_delay_seconds = 10
      timeout_seconds       = 2
      period_seconds        = 15
      failure_threshold     = 3
      http_get = {
        path = "/healthz/live"
        port = local.effective_listen_port
      }
    }
  } : null

  # Stage 2 SDK configuration object (100% plan-time known across all topologies)
  stage2_sdk_config = {
    bridge_slug                    = var.bridge_slug
    project_id                     = var.project_id
    region                         = var.region
    name_prefix                    = var.name_prefix
    backend_profile                = var.backend_profile
    schema_mode                    = var.schema_mode
    auth_mode                      = var.auth_mode
    audit_profile                  = var.audit_profile
    audit_schema_version           = "bridge.audit.v1"
    audit_log_raw_keys             = var.audit_log_raw_keys
    auto_provision_dev             = var.auto_provision_dev
    immutable_audit_retention_days = var.immutable_audit_retention_days
    workload_sa_email              = var.workload_sa_email
    workforce_identity_pool_id     = var.workforce_identity_pool_id
    workload_identity_pool_id      = var.workload_identity_pool_id
    workforce_principal_set        = local.workforce_principal_set
    oidc_jwks_uri                  = var.oidc_jwks_uri
    oidc_issuer                    = var.oidc_issuer
    sts_session_kms_key_id         = var.sts_session_kms_key_id
    direct_path_enabled            = var.direct_path_enabled
    gcp_resource_ids               = var.gcp_resource_ids
    labels                         = local.effective_labels
    extra                          = var.stage2_extra_config
  }
}

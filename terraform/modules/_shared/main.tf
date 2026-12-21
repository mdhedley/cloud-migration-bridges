# =============================================================================
# Bridge Runtime Environment Contract & Hardened GKE 1.29+ Native Sidecar Spec
# =============================================================================

data "google_project" "current" {
  count      = var.deployment_topology == "cloud_run_internal" && var.project_number == null ? 1 : 0
  project_id = var.project_id
}

locals {
  # Exact bridgecore runtime environment contract; placed last during merge so
  # caller extra_env_vars cannot weaken AUTH_MODE, passthrough, or DDL guards.
  bridge_base_env = {
    BRIDGE_NAME                           = local.service_name
    BRIDGE_LISTEN_ADDR                    = local.bridge_listen_addr
    GCP_PROJECT_ID                        = var.project_id
    GCP_REGION                            = var.region
    BACKEND_PROFILE                       = var.backend_profile
    AUTH_MODE                             = var.auth_mode
    BRIDGE_ALLOW_NON_LOOPBACK_PASSTHROUGH = "false"
    SCHEMA_MODE                           = var.schema_mode
    AUTO_PROVISION_DEV                    = tostring(var.auto_provision_dev)
    ALLOW_DESTRUCTIVE_DEV                 = tostring(var.allow_destructive_dev)
    AUDIT_PROFILE                         = var.audit_profile
    AUDIT_LOG_RAW_KEYS                    = tostring(var.audit_log_raw_keys)
    AUDIT_READ_SAMPLE_RATE                = tostring(var.audit_read_sample_rate)
    BRIDGE_SHUTDOWN_DRAIN_DELAY           = local.effective_shutdown_drain_delay
    BRIDGE_SHUTDOWN_TIMEOUT               = local.effective_shutdown_timeout
  }

  bridge_optional_env = merge(
    var.workforce_identity_pool_id != null ? { WORKFORCE_IDENTITY_POOL_ID = var.workforce_identity_pool_id } : {},
    var.workload_identity_pool_id != null ? { WORKLOAD_IDENTITY_POOL_ID = var.workload_identity_pool_id } : {},
    var.oidc_jwks_uri != null ? { OIDC_JWKS_URI = var.oidc_jwks_uri } : {},
    var.oidc_issuer != null ? { OIDC_ISSUER = var.oidc_issuer } : {},
    length(var.oidc_audiences) > 0 ? { OIDC_AUDIENCE = join(",", var.oidc_audiences) } : {},
    var.sts_session_kms_key_id != null ? { STS_SESSION_KMS_KEY_ID = var.sts_session_kms_key_id } : {},
    var.direct_path_enabled ? { GOOGLE_CLOUD_ENABLE_DIRECT_PATH_XDS = "true" } : {},
    var.amqp_tcp_port != null && var.deployment_topology == "sidecar_spec" ? { AMQP_TCP_ADDR = "127.0.0.1:${var.amqp_tcp_port}" } : {},
  )

  # Strip all _shared-managed optional security/identity/network keys from
  # caller extra_env_vars so unvalidated values cannot be injected when the
  # corresponding Terraform variables are null or disabled.
  reserved_optional_env_keys = toset([
    "WORKFORCE_IDENTITY_POOL_ID",
    "WORKLOAD_IDENTITY_POOL_ID",
    "OIDC_JWKS_URI",
    "OIDC_ISSUER",
    "OIDC_AUDIENCE",
    "STS_SESSION_KMS_KEY_ID",
    "GOOGLE_CLOUD_ENABLE_DIRECT_PATH_XDS",
    "AMQP_TCP_ADDR",
  ])

  filtered_extra_env_vars = {
    for k, v in var.extra_env_vars : k => v
    if !contains(local.reserved_optional_env_keys, k)
  }

  bridge_container_env = merge(
    local.filtered_extra_env_vars,
    local.bridge_optional_env,
    local.bridge_base_env,
  )

  bridge_container_env_list = [
    for k in sort(keys(local.bridge_container_env)) : {
      name  = k
      value = local.bridge_container_env[k]
    }
  ]

  k8s_sidecar_ports = concat(
    [
      {
        name          = "http"
        containerPort = local.effective_listen_port
        protocol      = "TCP"
      }
    ],
    var.amqp_tcp_port != null ? [
      {
        name          = "amqp"
        containerPort = var.amqp_tcp_port
        protocol      = "TCP"
      }
    ] : []
  )

  # Hardened GKE 1.29+ native sidecar initContainer spec (distroless UID/GID 65532)
  k8s_native_sidecar_spec = var.deployment_topology == "sidecar_spec" ? {
    name            = local.container_name
    image           = local.bridge_image
    imagePullPolicy = var.k8s_image_pull_policy
    restartPolicy   = "Always"
    ports           = local.k8s_sidecar_ports
    env             = local.bridge_container_env_list
    resources = {
      requests = {
        cpu    = var.k8s_cpu_request
        memory = var.k8s_memory_request
      }
      limits = {
        cpu    = var.sidecar_cpu_limit
        memory = var.sidecar_memory_limit
      }
    }
    securityContext = {
      runAsNonRoot             = true
      runAsUser                = 65532
      runAsGroup               = 65532
      readOnlyRootFilesystem   = true
      allowPrivilegeEscalation = false
      capabilities = {
        drop = ["ALL"]
      }
      seccompProfile = {
        type = "RuntimeDefault"
      }
    }
    startupProbe = {
      httpGet = {
        path   = "/healthz/ready"
        port   = local.effective_listen_port
        scheme = "HTTP"
      }
      initialDelaySeconds = 0
      periodSeconds       = local.effective_startup_probe_period_seconds
      timeoutSeconds      = 2
      failureThreshold    = 30
    }
    readinessProbe = {
      httpGet = {
        path   = "/healthz/ready"
        port   = local.effective_listen_port
        scheme = "HTTP"
      }
      initialDelaySeconds = 1
      periodSeconds       = 5
      timeoutSeconds      = 2
      failureThreshold    = 3
    }
    livenessProbe = {
      httpGet = {
        path   = "/healthz/live"
        port   = local.effective_listen_port
        scheme = "HTTP"
      }
      initialDelaySeconds = 10
      periodSeconds       = 15
      timeoutSeconds      = 2
      failureThreshold    = 3
    }
  } : null
}

# =============================================================================
# Standalone VPC-Internal Cloud Run Service (deployment_topology = cloud_run_internal)
# =============================================================================

resource "google_cloud_run_v2_service" "internal" {
  count = var.deployment_topology == "cloud_run_internal" ? 1 : 0

  project             = var.project_id
  location            = var.region
  name                = local.service_name
  ingress             = "INGRESS_TRAFFIC_INTERNAL_ONLY"
  deletion_protection = var.deletion_protection
  labels              = local.effective_labels

  template {
    service_account                  = var.workload_sa_email
    labels                           = local.effective_labels
    max_instance_request_concurrency = var.cloud_run_max_concurrency

    scaling {
      min_instance_count = var.min_instance_count
      max_instance_count = var.max_instance_count
    }

    dynamic "vpc_access" {
      for_each = var.vpc_network_id != null ? [1] : []
      content {
        egress = var.vpc_egress
        network_interfaces {
          network    = var.vpc_network_id
          subnetwork = var.vpc_subnetwork_id
        }
      }
    }

    containers {
      name  = local.container_name
      image = local.bridge_image

      ports {
        name           = local.cloud_run_port_name
        container_port = local.effective_listen_port
      }

      dynamic "env" {
        for_each = local.bridge_container_env_list
        content {
          name  = env.value.name
          value = env.value.value
        }
      }

      resources {
        limits = {
          cpu    = var.sidecar_cpu_limit
          memory = var.sidecar_memory_limit
        }
        cpu_idle          = local.effective_cpu_idle
        startup_cpu_boost = var.sidecar_startup_cpu_boost
      }

      startup_probe {
        initial_delay_seconds = 0
        timeout_seconds       = 2
        period_seconds        = local.effective_startup_probe_period_seconds
        failure_threshold     = 30
        http_get {
          path = "/healthz/ready"
          port = local.effective_listen_port
        }
      }

      liveness_probe {
        initial_delay_seconds = 10
        timeout_seconds       = 2
        period_seconds        = 15
        failure_threshold     = 3
        http_get {
          path = "/healthz/live"
          port = local.effective_listen_port
        }
      }
    }
  }
}

# =============================================================================
# Layer 4 Immutable Audit Log Bucket, Sink & Data Access Audit Config
# =============================================================================

resource "google_logging_project_bucket_config" "bridge_audit" {
  count = local.create_audit_sink ? 1 : 0

  project          = var.project_id
  location         = var.audit_log_bucket_location
  bucket_id        = local.audit_bucket_id
  description      = "Bridge Layer 4 audit log bucket (bridge.audit.v1) for ${local.service_name}; locked under compliance_strict."
  retention_days   = var.immutable_audit_retention_days
  locked           = var.audit_profile == "compliance_strict"
  enable_analytics = true
}

resource "google_logging_project_sink" "bridge_audit" {
  count = local.create_audit_sink ? 1 : 0

  project                = var.project_id
  name                   = local.audit_sink_name
  description            = "Routes bridge.audit.v1 structured audit logs to dedicated audit bucket ${local.audit_bucket_id}."
  destination            = "logging.googleapis.com/projects/${var.project_id}/locations/${var.audit_log_bucket_location}/buckets/${google_logging_project_bucket_config.bridge_audit[0].bucket_id}"
  filter                 = "jsonPayload.schemaVersion=\"bridge.audit.v1\" AND (resource.labels.service_name=\"${local.service_name}\" OR resource.labels.container_name=\"${var.bridge_slug}\")"
  unique_writer_identity = true
}

# Note: Same-project Cloud Logging bucket sinks have an empty writer_identity per
# Cloud Logging REST v2 projects.sinks semantics (Cloud Logging routes natively
# within the same project without an explicit roles/logging.bucketWriter binding).

resource "google_project_iam_audit_config" "data_access" {
  for_each = toset(var.manage_project_iam_audit_config && var.audit_profile != "minimal" ? var.audit_config_services : [])

  project = var.project_id
  service = each.value

  dynamic "audit_log_config" {
    for_each = toset(
      var.audit_profile == "compliance_strict"
      ? ["ADMIN_READ", "DATA_READ", "DATA_WRITE"]
      : ["ADMIN_READ", "DATA_WRITE"]
    )
    content {
      log_type = audit_log_config.value
    }
  }
}

# =============================================================================
# Workload IAM Helpers (Audit Log Writer, STS KMS AEAD, Custom Pub/Sub Seek)
# =============================================================================

resource "google_project_iam_member" "audit_log_writer" {
  count = var.enable_audit_log_writer_iam == false ? 0 : (
    var.audit_profile == "minimal" ? 0 : (
      var.enable_audit_log_writer_iam == true ? 1 : (
        var.workload_sa_email != null ? 1 : 0
      )
    )
  )

  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = "serviceAccount:${var.workload_sa_email}"

  lifecycle {
    precondition {
      condition     = var.workload_sa_email != null
      error_message = "workload_sa_email must be non-null when enable_audit_log_writer_iam is true and audit_profile is not \"minimal\"."
    }
  }
}

resource "google_kms_crypto_key_iam_member" "sts_session_aead" {
  count = var.enable_kms_sts_iam == false ? 0 : (
    var.auth_mode != "FEDERATED_PRINCIPAL" ? 0 : (
      var.enable_kms_sts_iam == true ? 1 : (
        var.sts_session_kms_key_id == null ? 0 : (
          var.workload_sa_email != null ? 1 : 0
        )
      )
    )
  )

  crypto_key_id = var.sts_session_kms_key_id
  role          = "roles/cloudkms.cryptoKeyEncrypterDecrypter"
  member        = "serviceAccount:${var.workload_sa_email}"

  lifecycle {
    precondition {
      condition     = var.sts_session_kms_key_id != null
      error_message = "sts_session_kms_key_id must be non-null when enable_kms_sts_iam is true and auth_mode is \"FEDERATED_PRINCIPAL\"."
    }

    precondition {
      condition     = var.workload_sa_email != null
      error_message = "workload_sa_email must be non-null when enable_kms_sts_iam is true and auth_mode is \"FEDERATED_PRINCIPAL\"."
    }
  }
}

resource "google_project_iam_custom_role" "pubsub_seek" {
  count = var.enable_pubsub_seek_role ? 1 : 0

  project     = var.project_id
  role_id     = local.pubsub_seek_role_id
  title       = "Bridge Pub/Sub Seek Subscriber (${local.service_name})"
  description = "Least-privilege subscriber role for Pub/Sub consume and time-based seek (GCP IAM has no pubsub.subscriptions.seek permission; timestamp seek uses pubsub.subscriptions.consume)."
  stage       = "GA"
  permissions = [
    "pubsub.subscriptions.consume",
    "pubsub.subscriptions.get",
  ]
}

resource "google_pubsub_subscription_iam_member" "pubsub_seek" {
  count = !var.enable_pubsub_seek_role ? 0 : (
    var.enable_pubsub_seek_subscription_iam == false ? 0 : (
      length(var.pubsub_seek_subscription_ids) == 0 ? 0 : (
        var.enable_pubsub_seek_subscription_iam == true ? length(var.pubsub_seek_subscription_ids) : (
          var.workload_sa_email != null ? length(var.pubsub_seek_subscription_ids) : 0
        )
      )
    )
  )

  project      = var.project_id
  subscription = var.pubsub_seek_subscription_ids[count.index]
  role         = google_project_iam_custom_role.pubsub_seek[0].name
  member       = "serviceAccount:${var.workload_sa_email}"

  lifecycle {
    precondition {
      condition     = var.workload_sa_email != null
      error_message = "workload_sa_email must be non-null when enable_pubsub_seek_subscription_iam is true and pubsub_seek_subscription_ids is non-empty."
    }
  }
}

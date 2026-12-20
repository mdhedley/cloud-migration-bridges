# =============================================================================
# Canonical 18 Inputs
# =============================================================================

variable "project_id" {
  description = "Target GCP Project ID hosting Cloud Run, Eventarc, Pub/Sub Push, Cloud Scheduler, audit sinks, and IAM bindings."
  type        = string
  nullable    = false

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,28}[a-z0-9]$", var.project_id))
    error_message = "project_id must be a non-empty lowercase GCP project ID matching ^[a-z][a-z0-9-]{1,28}[a-z0-9]$."
  }
}

variable "project_number" {
  description = "Optional numeric GCP project number used for deterministic Cloud Run v2 URLs (https://<service>-<project_number>.<region>.run.app). When null in cloud_run_internal topology, resolved automatically via data.google_project.current."
  type        = string
  default     = null

  validation {
    condition     = var.project_number == null || can(regex("^[0-9]+$", var.project_number))
    error_message = "project_number must be null or a numeric GCP project number string (digits only)."
  }
}

variable "region" {
  description = "Primary GCP region (for example, us-central1) for Cloud Run, Eventarc, and Cloud Scheduler resources."
  type        = string
  nullable    = false

  validation {
    condition     = can(regex("^[a-z]+-[a-z0-9]+[0-9]$", var.region))
    error_message = "region must be a valid GCP region identifier (for example, us-central1 or europe-west4)."
  }
}

variable "name_prefix" {
  description = "Naming prefix applied to managed resources for multi-environment isolation."
  type        = string
  default     = "bridge"
  nullable    = false

  validation {
    condition     = can(regex("^[a-z]([a-z0-9-]{0,29}[a-z0-9])?$", var.name_prefix))
    error_message = "name_prefix must start with a lowercase letter, end with a lowercase letter or digit, and contain only lowercase letters, digits, and hyphens (max 31 chars)."
  }
}

variable "deployment_topology" {
  description = "Bridge deployment topology: sidecar_spec, cloud_run_internal, or resources_only."
  type        = string
  default     = "sidecar_spec"
  nullable    = false

  validation {
    condition     = contains(["sidecar_spec", "cloud_run_internal", "resources_only"], var.deployment_topology)
    error_message = "deployment_topology must be one of: \"sidecar_spec\", \"cloud_run_internal\", \"resources_only\"."
  }
}

variable "auth_mode" {
  description = "3-mode cryptographic caller identity: FEDERATED_PRINCIPAL, VERIFIED_HMAC_MAPPING, or WORKLOAD_PASSTHROUGH."
  type        = string
  default     = "FEDERATED_PRINCIPAL"
  nullable    = false

  validation {
    condition     = contains(["FEDERATED_PRINCIPAL", "VERIFIED_HMAC_MAPPING", "WORKLOAD_PASSTHROUGH"], var.auth_mode)
    error_message = "auth_mode must be one of: \"FEDERATED_PRINCIPAL\", \"VERIFIED_HMAC_MAPPING\", \"WORKLOAD_PASSTHROUGH\"."
  }

  validation {
    condition     = !(var.deployment_topology == "cloud_run_internal" && var.auth_mode == "WORKLOAD_PASSTHROUGH")
    error_message = "WORKLOAD_PASSTHROUGH is forbidden with cloud_run_internal."
  }
}

variable "workforce_identity_pool_id" {
  description = "Optional GCP Workforce Identity Pool ID for FEDERATED_PRINCIPAL principalSubject attribution."
  type        = string
  default     = null
}

variable "oidc_jwks_uri" {
  description = "Optional upstream IdP HTTPS OIDC JWKS URI."
  type        = string
  default     = null
}

variable "oidc_issuer" {
  description = "Optional expected HTTPS OIDC issuer (iss) URL."
  type        = string
  default     = null
}

variable "sts_session_kms_key_id" {
  description = "Optional Cloud KMS CryptoKey resource ID used to seal stateless session keys."
  type        = string
  default     = null
}

variable "audit_profile" {
  description = "Cloud Audit Logs & Layer 4 bridge.audit.v1 profile: mutations_and_denials, compliance_strict, or minimal."
  type        = string
  default     = "mutations_and_denials"
  nullable    = false

  validation {
    condition     = contains(["mutations_and_denials", "compliance_strict", "minimal"], var.audit_profile)
    error_message = "audit_profile must be one of: \"mutations_and_denials\", \"compliance_strict\", \"minimal\"."
  }
}

variable "immutable_audit_retention_days" {
  description = "Retention period in days (1-3650) for the Cloud Logging audit bucket."
  type        = number
  default     = 365
  nullable    = false

  validation {
    condition     = var.immutable_audit_retention_days >= 1 && var.immutable_audit_retention_days <= 3650 && floor(var.immutable_audit_retention_days) == var.immutable_audit_retention_days
    error_message = "immutable_audit_retention_days must be an integer between 1 and 3650."
  }
}

variable "backend_profile" {
  description = "Backing GCP execution profile: cloud-run-eventarc, cloudrun-cloudtasks-long-async, or pubsub."
  type        = string
  default     = "cloud-run-eventarc"
  nullable    = false

  validation {
    condition     = contains(["cloud-run-eventarc", "cloudrun-cloudtasks-long-async", "pubsub"], var.backend_profile)
    error_message = "backend_profile must be one of: \"cloud-run-eventarc\", \"cloudrun-cloudtasks-long-async\", \"pubsub\"."
  }
}

variable "schema_mode" {
  description = "Data representation mode: BILINGUAL_NATIVE or STRICT_ENVELOPE."
  type        = string
  default     = "BILINGUAL_NATIVE"
  nullable    = false

  validation {
    condition     = contains(["BILINGUAL_NATIVE", "STRICT_ENVELOPE"], var.schema_mode)
    error_message = "schema_mode must be one of: \"BILINGUAL_NATIVE\", \"STRICT_ENVELOPE\"."
  }
}

variable "auto_provision_dev" {
  description = "Enables AUTO_PROVISION_DEV=true for non-production/emulator environments."
  type        = bool
  default     = false
  nullable    = false
}

variable "workload_sa_email" {
  description = "Optional existing workload GCP Service Account email granted least-privilege OIDC invoker and event receiver IAM bindings."
  type        = string
  default     = null
}

variable "bridge_image_tag" {
  description = "Pinned immutable OCI image tag or sha256 digest for the distroless serverless-runtime-shims container."
  type        = string
  default     = "v0.5.1"
  nullable    = false

  validation {
    condition     = lower(var.bridge_image_tag) != "latest" && !startswith(lower(var.bridge_image_tag), "latest@")
    error_message = "bridge_image_tag must be a pinned OCI tag or digest (floating 'latest' is forbidden)."
  }
}

variable "vpc_network_id" {
  description = "VPC network resource ID required when deployment_topology is cloud_run_internal."
  type        = string
  default     = null
}

variable "labels" {
  description = "User GCP resource labels applied to managed resources."
  type        = map(string)
  default     = {}
  nullable    = false
}

# =============================================================================
# Serverless Runtime Shim Inputs (Safe AWS Lambda & Azure Functions Defaults)
# =============================================================================

variable "source_runtime" {
  description = "Source serverless runtime: aws-lambda (defaults max_instance_request_concurrency=1) or azure-functions."
  type        = string
  default     = "aws-lambda"
  nullable    = false

  validation {
    condition     = contains(["aws-lambda", "azure-functions"], var.source_runtime)
    error_message = "source_runtime must be \"aws-lambda\" or \"azure-functions\"."
  }
}

variable "max_instance_request_concurrency" {
  description = "Maximum concurrent requests per Cloud Run instance. When null, safely defaults to 1 for aws-lambda and 80 for azure-functions."
  type        = number
  default     = null

  validation {
    condition     = var.max_instance_request_concurrency == null ? true : try(var.max_instance_request_concurrency >= 1 && var.max_instance_request_concurrency <= 1000 && floor(var.max_instance_request_concurrency) == var.max_instance_request_concurrency, false)
    error_message = "max_instance_request_concurrency must be null or an integer between 1 and 1000."
  }
}

variable "timeout_seconds" {
  description = "Function invocation timeout in seconds (1-3600). Pub/Sub push triggers enforce timeout_seconds <= 580 and ack_deadline_seconds >= timeout_seconds + 10."
  type        = number
  default     = 300
  nullable    = false

  validation {
    condition     = var.timeout_seconds >= 1 && var.timeout_seconds <= 3600 && floor(var.timeout_seconds) == var.timeout_seconds
    error_message = "timeout_seconds must be an integer between 1 and 3600."
  }
}

variable "http_format" {
  description = "Default synchronous HTTP event envelope: APIGW_V2, APIGW_V1, ALB, or FUNCTION_URL."
  type        = string
  default     = "APIGW_V2"
  nullable    = false

  validation {
    condition     = contains(["APIGW_V2", "APIGW_V1", "ALB", "FUNCTION_URL"], var.http_format)
    error_message = "http_format must be one of: APIGW_V2, APIGW_V1, ALB, FUNCTION_URL."
  }
}

variable "pubsub_target" {
  description = "Default Pub/Sub push event envelope: SQS, SNS, or KINESIS."
  type        = string
  default     = "SQS"
  nullable    = false

  validation {
    condition     = contains(["SQS", "SNS", "KINESIS"], var.pubsub_target)
    error_message = "pubsub_target must be one of: SQS, SNS, KINESIS."
  }
}

variable "lambda_runtime_listen_addr" {
  description = "Loopback listen address for the internal AWS Lambda Runtime/Extensions/Telemetry API (:9001)."
  type        = string
  default     = "127.0.0.1:9001"
  nullable    = false

  validation {
    condition     = can(regex("^(127\\.0\\.0\\.1|\\[::1\\]|localhost):[0-9]{1,5}$", var.lambda_runtime_listen_addr))
    error_message = "lambda_runtime_listen_addr must bind strictly to loopback (127.0.0.1:<port>, [::1]:<port>, or localhost:<port>)."
  }
}

variable "triggers" {
  description = "Declarative Eventarc, Pub/Sub Push, and Cloud Scheduler triggers bound to the serverless shim."
  type = map(object({
    type                  = string
    bucket                = optional(string, null)
    database              = optional(string, "(default)")
    document_pattern      = optional(string, null)
    event_type            = optional(string, null)
    topic_name            = optional(string, null)
    shim_target           = optional(string, null)
    ack_deadline_seconds  = optional(number, null)
    dead_letter_topic     = optional(string, null)
    max_delivery_attempts = optional(number, 5)
    cron                  = optional(string, null)
    time_zone             = optional(string, "Etc/UTC")
    target_path           = optional(string, "/")
    target_uri            = optional(string, null)
  }))
  default  = {}
  nullable = false

  validation {
    condition = alltrue([
      for k, t in var.triggers : contains(["gcs_finalized", "firestore_written", "pubsub_push", "schedule", "eventarc_custom"], t.type)
    ])
    error_message = "Each trigger type must be one of: gcs_finalized, firestore_written, pubsub_push, schedule, eventarc_custom."
  }

  validation {
    condition = alltrue([
      for k, t in var.triggers : (
        t.type != "pubsub_push" ? true : (
          t.ack_deadline_seconds == null ? false : (
            var.timeout_seconds <= 580 &&
            t.ack_deadline_seconds >= var.timeout_seconds + 10 &&
            t.ack_deadline_seconds <= 600
          )
        )
      )
    ])
    error_message = "pubsub_push triggers require timeout_seconds <= 580 and ack_deadline_seconds >= timeout_seconds + 10 (and <= 600s Pub/Sub ceiling)."
  }

  validation {
    condition = alltrue([
      for k, t in var.triggers : t.type != "gcs_finalized" ? true : try(trimspace(t.bucket) != "", false)
    ])
    error_message = "gcs_finalized triggers require a non-empty bucket name."
  }

  validation {
    condition = alltrue([
      for k, t in var.triggers : t.type != "pubsub_push" ? true : try(trimspace(t.topic_name) != "", false)
    ])
    error_message = "pubsub_push triggers require a non-empty topic_name."
  }

  validation {
    condition = alltrue([
      for k, t in var.triggers : t.type != "schedule" ? true : try(trimspace(t.cron) != "", false)
    ])
    error_message = "schedule triggers require a non-empty cron expression."
  }

  validation {
    condition = alltrue([
      for k, t in var.triggers : (
        !contains(["pubsub_push", "schedule"], t.type) ? true : (
          var.deployment_topology == "cloud_run_internal"
          ? (t.target_uri == null ? true : !can(regex("^https?://(127\\.0\\.0\\.1|localhost|\\[::1\\])(:|/|$)", lower(t.target_uri))))
          : try(startswith(lower(trimspace(t.target_uri)), "https://") && !can(regex("^https://(127\\.0\\.0\\.1|localhost|\\[::1\\])(:|/|$)", lower(trimspace(t.target_uri)))), false)
        )
      )
    ])
    error_message = "pubsub_push and schedule triggers require an explicit non-loopback https:// target_uri when deployment_topology is not cloud_run_internal."
  }
}

variable "listen_port" {
  description = "Optional override for bridge HTTP listen port (defaults to canonical port 8080 in _shared)."
  type        = number
  default     = null
}

variable "sidecar_cpu_idle" {
  description = "Request-scoped CPU throttling between invocations (true by default to match serverless billing)."
  type        = bool
  default     = true
  nullable    = false
}

variable "sidecar_startup_cpu_boost" {
  description = "Enables Cloud Run startup_cpu_boost during INIT phase."
  type        = bool
  default     = true
  nullable    = false
}

variable "enable_immutable_audit_sink" {
  description = "When true and audit_profile != minimal, provisions immutable Cloud Logging audit bucket and sink."
  type        = bool
  default     = true
  nullable    = false
}

variable "allow_destructive_dev" {
  description = "Enables ALLOW_DESTRUCTIVE_DEV=true for ephemeral dev/emulator teardown."
  type        = bool
  default     = false
  nullable    = false
}

variable "audit_log_raw_keys" {
  description = "When true, emits raw keys instead of salted SHA-256 keyHash in audit logs."
  type        = bool
  default     = false
  nullable    = false
}

variable "audit_read_sample_rate" {
  description = "Sampling rate in [0.0, 1.0] for Layer 4 audit read logs."
  type        = number
  default     = 0
  nullable    = false
}

variable "audit_config_services" {
  description = "Optional override list of GCP API service names for Data Access Audit Logs."
  type        = list(string)
  default     = []
  nullable    = false
}

variable "oidc_audiences" {
  description = "Optional list of accepted OIDC aud claim values."
  type        = list(string)
  default     = []
  nullable    = false
}

variable "direct_path_enabled" {
  description = "When true, enables gRPC DirectPath-xDS transport."
  type        = bool
  default     = false
  nullable    = false
}

variable "workload_identity_pool_id" {
  description = "Optional GCP Workload Identity Pool ID wired to WORKLOAD_IDENTITY_POOL_ID."
  type        = string
  default     = null

  validation {
    condition     = var.workload_identity_pool_id == null ? true : try(trimspace(var.workload_identity_pool_id) != "" && !can(regex("[\\s\"'\\\\]", var.workload_identity_pool_id)), false)
    error_message = "workload_identity_pool_id must be null or a non-blank string without whitespace, quotes, or backslashes."
  }
}

variable "vpc_subnetwork_id" {
  description = "Optional VPC subnetwork resource ID paired with vpc_network_id for Cloud Run Direct VPC Egress."
  type        = string
  default     = null

  validation {
    condition     = var.vpc_subnetwork_id == null ? true : try(trimspace(var.vpc_subnetwork_id) != "" && !can(regex("[\\s\"'\\\\]", var.vpc_subnetwork_id)), false)
    error_message = "vpc_subnetwork_id must be null or a non-blank VPC subnetwork resource ID without whitespace, quotes, or backslashes."
  }
}

variable "manage_project_iam_audit_config" {
  description = "When true (default), manages authoritative google_project_iam_audit_config resources for audit_config_services. Set false on secondary bridge modules sharing one GCP project."
  type        = bool
  default     = true
  nullable    = false
}

variable "enable_workload_iam" {
  description = "Controls module-managed IAM bindings for workload_sa_email. null (default) auto-detects from workload_sa_email; true enables single-apply composition when workload_sa_email is unknown at plan time; false skips IAM creation."
  type        = bool
  default     = null
}

variable "enable_dlq_service_agent_iam" {
  description = "When true, grants roles/pubsub.publisher on DLQ topics and roles/pubsub.subscriber on push subscriptions with dead_letter_policy to the Pub/Sub service agent."
  type        = bool
  default     = false
  nullable    = false
}

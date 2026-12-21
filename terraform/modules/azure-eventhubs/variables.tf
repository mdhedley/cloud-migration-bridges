# =============================================================================
# Canonical 18 Inputs
# =============================================================================

variable "project_id" {
  description = "Target GCP Project ID hosting Pub/Sub Event Hub topics, partition subscriptions, audit sinks, IAM bindings, and optional internal Cloud Run services."
  type        = string
  nullable    = false

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,28}[a-z0-9]$", var.project_id))
    error_message = "project_id must be a non-empty lowercase GCP project ID matching ^[a-z][a-z0-9-]{1,28}[a-z0-9]$."
  }
}

variable "region" {
  description = "Primary GCP region (for example, us-central1) for regional Cloud Run services and backing resources."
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
  description = "Optional Cloud KMS CryptoKey resource ID used to seal stateless session keys and CMEK-encrypt Pub/Sub topics."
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
  description = "Backing GCP messaging profile: pubsub or cloud-pubsub."
  type        = string
  default     = "pubsub"
  nullable    = false

  validation {
    condition     = contains(["pubsub", "cloud-pubsub"], var.backend_profile)
    error_message = "backend_profile must be \"pubsub\" or \"cloud-pubsub\"."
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
  description = "Optional existing workload GCP Service Account email granted least-privilege IAM bindings."
  type        = string
  default     = null
}

variable "bridge_image_tag" {
  description = "Pinned immutable OCI image tag or sha256 digest for the distroless azure-eventhubs container."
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
# Bridge-Specific Inputs (All Defaulting Empty / Safe)
# =============================================================================

variable "event_hubs" {
  description = "List of Azure Event Hubs to provision in Cloud Pub/Sub with ordered, retained, partition-filtered consumer-group subscriptions."
  type = list(object({
    name                 = string
    partition_count      = optional(number, 4)
    retention_hours      = optional(number, 24)
    consumer_groups      = optional(list(string), ["$Default"])
    ack_deadline_seconds = optional(number, 60)
  }))
  default  = []
  nullable = false

  validation {
    condition = alltrue([
      for h in var.event_hubs :
      can(regex("^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$", h.name)) &&
      h.partition_count >= 1 && h.partition_count <= 32 &&
      floor(h.partition_count) == h.partition_count &&
      h.retention_hours >= 1 && h.retention_hours <= 168 &&
      floor(h.retention_hours) == h.retention_hours &&
      length(h.consumer_groups) >= 1 &&
      h.ack_deadline_seconds >= 10 && h.ack_deadline_seconds <= 600
    ])
    error_message = "Each Event Hub must have valid name, partition_count in 1..32, retention_hours in 1..168, >= 1 consumer group, and ack_deadline_seconds in 10..600."
  }
}

variable "default_partition_count" {
  description = "Default virtual partition count wired to DEFAULT_PARTITION_COUNT for Stage 1 auto-provisioned Event Hubs."
  type        = number
  default     = 4
  nullable    = false

  validation {
    condition     = var.default_partition_count >= 1 && var.default_partition_count <= 32 && floor(var.default_partition_count) == var.default_partition_count
    error_message = "default_partition_count must be an integer between 1 and 32."
  }
}

variable "max_batch_bytes" {
  description = "Maximum batch/message payload size in bytes wired to MAX_MESSAGE_BYTES (up to 1 MiB Event Hubs Standard/Premium cap)."
  type        = number
  default     = 1048576
  nullable    = false

  validation {
    condition     = var.max_batch_bytes >= 1024 && var.max_batch_bytes <= 1048576
    error_message = "max_batch_bytes must be between 1024 and 1048576."
  }
}

variable "enable_capture_gcs" {
  description = "When true, provisions a Pub/Sub Cloud Storage export subscription per Event Hub targeting capture_gcs_bucket."
  type        = bool
  default     = false
  nullable    = false
}

variable "capture_gcs_bucket" {
  description = "Target GCS bucket name for Event Hubs Capture export subscriptions when enable_capture_gcs is true."
  type        = string
  default     = null

  validation {
    condition     = !var.enable_capture_gcs || try(trimspace(var.capture_gcs_bucket) != "", false)
    error_message = "capture_gcs_bucket must be non-empty when enable_capture_gcs is true."
  }
}

variable "enable_capture_bigquery" {
  description = "When true, provisions a Pub/Sub BigQuery export subscription per Event Hub targeting capture_bigquery_table."
  type        = bool
  default     = false
  nullable    = false
}

variable "capture_bigquery_table" {
  description = "Target BigQuery table (<project>:<dataset>.<table>) for Event Hubs Capture export subscriptions when enable_capture_bigquery is true."
  type        = string
  default     = null

  validation {
    condition     = !var.enable_capture_bigquery || try(can(regex("^[^:]+:[^.]+\\.[^.]+$", var.capture_bigquery_table)), false)
    error_message = "capture_bigquery_table must match <project>:<dataset>.<table> when enable_capture_bigquery is true."
  }
}

# =============================================================================
# _shared Composition Overrides
# =============================================================================

variable "bridge_image_registry" {
  description = "Container image registry prefix used for the distroless bridge image."
  type        = string
  default     = "ghcr.io/mdhedley/cloud-migration-bridges"
  nullable    = false
}

variable "pubsub_seek_role_id" {
  description = "Optional explicit custom IAM role ID override for Pub/Sub Seek (delegated to _shared)."
  type        = string
  default     = null
}

variable "enable_pubsub_seek_subscription_iam" {
  description = "Controls subscription-level custom Pub/Sub Seek IAM bindings in _shared."
  type        = bool
  default     = null
}

variable "listen_port" {
  description = "Optional override for bridge HTTP/WS listen port (defaults to canonical port 8088 in _shared)."
  type        = number
  default     = null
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
}

variable "vpc_subnetwork_id" {
  description = "Optional VPC subnetwork resource ID paired with vpc_network_id for Cloud Run Direct VPC Egress."
  type        = string
  default     = null
}

variable "enable_http2" {
  description = "When true, sets the Cloud Run container port name to h2c instead of http1."
  type        = bool
  default     = false
  nullable    = false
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

variable "cmek_kms_key_id" {
  description = "Optional Cloud KMS CryptoKey resource ID for data-at-rest CMEK encryption of bridge-provisioned GCP resources (decoupled from sts_session_kms_key_id)."
  type        = string
  default     = null

  validation {
    condition     = var.cmek_kms_key_id == null ? true : try(trimspace(var.cmek_kms_key_id) != "" && !can(regex("[\\s\"'\\\\]", var.cmek_kms_key_id)), false)
    error_message = "cmek_kms_key_id must be null or a non-blank Cloud KMS CryptoKey resource ID without whitespace, quotes, or backslashes."
  }
}

variable "enable_cmek_service_agent_iam" {
  description = "When true, grants roles/cloudkms.cryptoKeyEncrypterDecrypter on configured CMEK keys to the corresponding GCP service agent(s)."
  type        = bool
  default     = false
  nullable    = false
}

variable "project_number" {
  description = "Optional numeric GCP project number used for GCP service agent emails. Falls back to data.google_project when omitted and needed."
  type        = string
  default     = null

  validation {
    condition     = var.project_number == null ? true : can(regex("^[0-9]+$", var.project_number))
    error_message = "project_number must contain digits only."
  }
}

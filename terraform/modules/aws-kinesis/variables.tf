# =============================================================================
# Canonical 18 Inputs
# =============================================================================

variable "project_id" {
  description = "Target GCP Project ID hosting Pub/Sub stream topics, shard subscriptions, audit sinks, IAM bindings, and optional internal Cloud Run services."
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
  description = "Optional Cloud KMS CryptoKey resource ID used to seal stateless session keys and CMEK-encrypt Pub/Sub stream topics."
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
  description = "Backing GCP profile for Kinesis streams (pubsub or memory)."
  type        = string
  default     = "pubsub"
  nullable    = false

  validation {
    condition     = contains(["pubsub", "memory"], var.backend_profile)
    error_message = "backend_profile must be one of: \"pubsub\", \"memory\"."
  }
}

variable "schema_mode" {
  description = "Payload mode: BILINGUAL_NATIVE (unpacks KPL batches and emits native Pub/Sub records) or STRICT_ENVELOPE (preserves raw/KPL wire payloads intact)."
  type        = string
  default     = "BILINGUAL_NATIVE"
  nullable    = false

  validation {
    condition     = contains(["BILINGUAL_NATIVE", "STRICT_ENVELOPE"], var.schema_mode)
    error_message = "schema_mode must be one of: \"BILINGUAL_NATIVE\", \"STRICT_ENVELOPE\"."
  }
}

variable "auto_provision_dev" {
  description = "Enables AUTO_PROVISION_DEV=true for non-production/emulator environments. Must remain false in production where Terraform owns stream DDL."
  type        = bool
  default     = false
  nullable    = false
}

variable "workload_sa_email" {
  description = "Optional existing workload GCP Service Account email granted least-privilege Pub/Sub publisher, subscriber, seek, and Cloud Monitoring metricWriter IAM bindings."
  type        = string
  default     = null
}

variable "bridge_image_tag" {
  description = "Pinned immutable OCI image tag, sha256 digest, or tag@sha256 digest for the distroless aws-kinesis bridge container."
  type        = string
  default     = "v0.5.1"
  nullable    = false
}

variable "vpc_network_id" {
  description = "VPC network resource ID required when deployment_topology == cloud_run_internal."
  type        = string
  default     = null
}

variable "labels" {
  description = "User GCP resource labels applied to all managed resources."
  type        = map(string)
  default     = {}
  nullable    = false
}

# =============================================================================
# Kinesis-Specific Stream & Protocol Inputs
# =============================================================================

variable "streams" {
  description = "Declarative AWS Kinesis Data Streams mapped to Cloud Pub/Sub topics (kin-<stream>) and ordered shard-filtered replayable subscriptions (kin-<stream>-<consumer>-shard-<k>)."
  type = list(object({
    name                = string
    virtual_shard_count = optional(number, 4)
    retention_hours     = optional(number, 24)
    efo_consumers       = optional(list(string), ["default"])
  }))
  default  = []
  nullable = false

  validation {
    condition     = length(distinct([for s in var.streams : s.name])) == length(var.streams)
    error_message = "streams must not contain duplicate stream names."
  }

  validation {
    condition = alltrue([
      for s in var.streams : (
        can(regex("^[a-zA-Z0-9_.-]{1,128}$", s.name)) &&
        s.virtual_shard_count >= 1 && s.virtual_shard_count <= 1024 && floor(s.virtual_shard_count) == s.virtual_shard_count &&
        s.retention_hours >= 24 && s.retention_hours <= 8760 && floor(s.retention_hours) == s.retention_hours &&
        s.efo_consumers != null &&
        length(coalesce(s.efo_consumers, [])) >= 1 &&
        length(distinct(coalesce(s.efo_consumers, []))) == length(coalesce(s.efo_consumers, [])) &&
        alltrue([for c in coalesce(s.efo_consumers, []) : c != null && can(regex("^[a-zA-Z0-9_.-]{1,128}$", c))])
      )
    ])
    error_message = "Each stream requires name (^[a-zA-Z0-9_.-]{1,128}$), integer virtual_shard_count (1..1024), integer retention_hours (24..8760), and >= 1 unique efo_consumers matching ^[a-zA-Z0-9_.-]{1,128}$."
  }
}

variable "virtual_shard_count" {
  description = "Default virtual shard count across the 128-bit MD5 hash ring (1..1024, default 4)."
  type        = number
  default     = 4
  nullable    = false

  validation {
    condition     = var.virtual_shard_count >= 1 && var.virtual_shard_count <= 1024 && floor(var.virtual_shard_count) == var.virtual_shard_count
    error_message = "virtual_shard_count must be an integer between 1 and 1024."
  }
}

variable "max_record_bytes" {
  description = "Maximum record payload size in bytes (1024..10485760, default 1048576 = 1 MiB)."
  type        = number
  default     = 1048576
  nullable    = false

  validation {
    condition     = var.max_record_bytes >= 1024 && var.max_record_bytes <= 10485760 && floor(var.max_record_bytes) == var.max_record_bytes
    error_message = "max_record_bytes must be an integer between 1024 and 10485760."
  }
}

variable "kpl_deaggregate" {
  description = "When true and schema_mode == BILINGUAL_NATIVE, unpacks KPL 0xF3899AC2 aggregated records with MD5 + protobuf verification."
  type        = bool
  default     = true
  nullable    = false
}

variable "enable_cloud_monitoring_sink" {
  description = "When true and workload_sa_email is set, grants roles/monitoring.metricWriter for built-in CloudWatch PutMetricData forwarding."
  type        = bool
  default     = false
  nullable    = false
}

# =============================================================================
# _shared Composition Overrides
# =============================================================================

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
  description = "Optional override for bridge HTTP/h2c listen port (defaults to canonical port 8087 in _shared)."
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
  description = "When true, exposes the bridge port with h2c (required for SubscribeToShard HTTP/2 EventStream multiplexing)."
  type        = bool
  default     = true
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

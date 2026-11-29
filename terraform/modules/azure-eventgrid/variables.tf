# =============================================================================
# Canonical 18 Inputs
# =============================================================================

variable "project_id" {
  description = "Target GCP Project ID hosting Eventarc Message Buses, Enrollments, Pipelines, Pub/Sub topics/subscriptions, audit sinks, and optional internal Cloud Run services."
  type        = string
  nullable    = false

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,28}[a-z0-9]$", var.project_id))
    error_message = "project_id must be a non-empty lowercase GCP project ID matching ^[a-z][a-z0-9-]{1,28}[a-z0-9]$."
  }
}

variable "region" {
  description = "Primary GCP region (for example, us-central1) for Eventarc Message Buses, Pipelines, and Cloud Run services."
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
  description = "Optional upstream Entra ID / OIDC HTTPS JWKS URI."
  type        = string
  default     = null
}

variable "oidc_issuer" {
  description = "Optional expected HTTPS OIDC issuer (iss) URL."
  type        = string
  default     = null
}

variable "sts_session_kms_key_id" {
  description = "Optional Cloud KMS CryptoKey resource ID used to encrypt Eventarc buses, pipelines, and Pub/Sub topics."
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
  description = "Backing GCP messaging profile: eventarc-pubsub, eventarc-advanced, pubsub, eventarc-pubsub-ordered, or pubsub-hybrid."
  type        = string
  default     = "eventarc-pubsub"
  nullable    = false

  validation {
    condition     = contains(["eventarc-pubsub", "eventarc-advanced", "pubsub", "eventarc-pubsub-ordered", "pubsub-hybrid"], var.backend_profile)
    error_message = "backend_profile must be one of: \"eventarc-pubsub\", \"eventarc-advanced\", \"pubsub\", \"eventarc-pubsub-ordered\", \"pubsub-hybrid\"."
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
  description = "Pinned immutable OCI image tag or sha256 digest for the distroless azure-eventgrid container."
  type        = string
  default     = "v0.1.0"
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
# Event Grid-Specific Inputs (All Safe Empty Defaults)
# =============================================================================

variable "custom_topics" {
  description = "Map of Event Grid Custom Topics mapped onto Eventarc Message Buses (or Pub/Sub) with optional CEL-filtered push subscriptions."
  type = map(object({
    backend      = optional(string, "eventarc")
    kms_key_name = optional(string, null)
    display_name = optional(string, null)
    push_subscriptions = optional(map(object({
      endpoint_type      = optional(string, "http")
      uri                = string
      cel_filter         = optional(string, "true")
      max_retry_attempts = optional(number, 5)
    })), {})
  }))
  default  = {}
  nullable = false

  validation {
    condition = alltrue([
      for k, t in var.custom_topics : contains(["eventarc", "pubsub"], t.backend)
    ])
    error_message = "Each custom_topics[*].backend must be \"eventarc\" or \"pubsub\"."
  }

  validation {
    condition = alltrue(flatten([
      for k, t in var.custom_topics : [
        for sk, s in coalesce(t.push_subscriptions, {}) : contains(["http", "cloud_run", "pubsub", "workflows"], s.endpoint_type)
      ]
    ]))
    error_message = "Each custom_topics[*].push_subscriptions[*].endpoint_type must be \"http\", \"cloud_run\", \"pubsub\", or \"workflows\"."
  }

  validation {
    condition = alltrue(flatten([
      for k, t in var.custom_topics : [
        for sk, s in coalesce(t.push_subscriptions, {}) : s.max_retry_attempts >= 0
      ]
    ]))
    error_message = "Each custom_topics[*].push_subscriptions[*].max_retry_attempts must be >= 0."
  }
}

variable "event_domains" {
  description = "Map of multi-tenant Event Domains mapped onto shared Eventarc Message Buses with egdomaintopic CEL enrollments."
  type = map(object({
    kms_key_name = optional(string, null)
    display_name = optional(string, null)
    domain_topics = optional(map(object({
      endpoint_type      = optional(string, "http")
      uri                = string
      max_retry_attempts = optional(number, 5)
    })), {})
  }))
  default  = {}
  nullable = false

  validation {
    condition = alltrue(flatten([
      for k, d in var.event_domains : [
        for dk, dt in coalesce(d.domain_topics, {}) : contains(["http", "cloud_run", "pubsub", "workflows"], dt.endpoint_type)
      ]
    ]))
    error_message = "Each event_domains[*].domain_topics[*].endpoint_type must be \"http\", \"cloud_run\", \"pubsub\", or \"workflows\"."
  }

  validation {
    condition = alltrue(flatten([
      for k, d in var.event_domains : [
        for dk, dt in coalesce(d.domain_topics, {}) : dt.max_retry_attempts >= 0
      ]
    ]))
    error_message = "Each event_domains[*].domain_topics[*].max_retry_attempts must be >= 0."
  }
}

variable "namespaces" {
  description = "Map of Event Grid Namespaces containing topics and Pull Delivery subscriptions backed by Cloud Pub/Sub."
  type = map(object({
    topics = optional(map(object({
      kms_key_name = optional(string, null)
      pull_subscriptions = optional(map(object({
        lock_duration_seconds = optional(number, 60)
        max_delivery_count    = optional(number, 10)
        filter                = optional(string, null)
        enable_dlq            = optional(bool, true)
      })), {})
    })), {})
  }))
  default  = {}
  nullable = false

  validation {
    condition = alltrue(flatten([
      for nk, ns in var.namespaces : [
        for tk, t in coalesce(ns.topics, {}) : [
          for sk, s in coalesce(t.pull_subscriptions, {}) : s.lock_duration_seconds >= 10 && s.lock_duration_seconds <= 600
        ]
      ]
    ]))
    error_message = "Each namespaces[*].topics[*].pull_subscriptions[*].lock_duration_seconds must be between 10 and 600."
  }

  validation {
    condition = alltrue(flatten([
      for nk, ns in var.namespaces : [
        for tk, t in coalesce(ns.topics, {}) : [
          for sk, s in coalesce(t.pull_subscriptions, {}) : s.max_delivery_count >= 5 && s.max_delivery_count <= 100
        ]
      ]
    ]))
    error_message = "Each namespaces[*].topics[*].pull_subscriptions[*].max_delivery_count must be between 5 and 100."
  }
}

variable "max_event_bytes" {
  description = "Maximum Event Grid event/batch payload size in bytes enforced by the Stage 1 bridge (default 1048576 = 1 MiB)."
  type        = number
  default     = 1048576
  nullable    = false

  validation {
    condition     = var.max_event_bytes >= 1024 && var.max_event_bytes <= 10485760
    error_message = "max_event_bytes must be between 1024 and 10485760."
  }
}

variable "listen_port" {
  description = "Optional override for bridge HTTP listen port (defaults to canonical port 8086 in _shared)."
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

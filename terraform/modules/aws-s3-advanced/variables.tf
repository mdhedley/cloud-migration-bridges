# =============================================================================
# Canonical 18 Inputs
# =============================================================================

variable "project_id" {
  description = "Target GCP Project ID hosting GCS buckets, optional Object Lock retention policies, KMS bindings, audit sinks, IAM bindings, and optional internal Cloud Run service."
  type        = string
  nullable    = false

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,28}[a-z0-9]$", var.project_id))
    error_message = "project_id must be a non-empty lowercase GCP project ID matching ^[a-z][a-z0-9-]{1,28}[a-z0-9]$."
  }
}

variable "region" {
  description = "Primary GCP region (for example, us-central1) for GCS buckets, Cloud Run services, and backing resources."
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
  description = "Optional Cloud KMS CryptoKey resource ID used to seal stateless STS session keys and provide CMEK for GCS buckets."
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
  description = "Backing GCP storage profile: gcs or cloud-storage."
  type        = string
  default     = "gcs"
  nullable    = false

  validation {
    condition     = contains(["gcs", "cloud-storage"], var.backend_profile)
    error_message = "backend_profile must be \"gcs\" or \"cloud-storage\"."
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
  description = "Optional existing workload GCP Service Account email granted least-privilege resource-level IAM bindings."
  type        = string
  default     = null
}

variable "bridge_image_tag" {
  description = "Pinned immutable OCI image tag or sha256 digest for the distroless aws-s3-advanced container."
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

variable "buckets" {
  description = "Optional list of S3 buckets to provision in GCS with versioning, optional Object Lock retention, CMEK, and MPU staging cleanup."
  type = list(object({
    name                            = string
    bucket_name                     = optional(string)
    location                        = optional(string)
    storage_class                   = optional(string, "STANDARD")
    versioning_enabled              = optional(bool, false)
    object_lock_enabled             = optional(bool, false)
    lock_bucket_retention_policy    = optional(bool, false)
    default_retention_days          = optional(number)
    default_retention_mode          = optional(string, "GOVERNANCE")
    abort_incomplete_multipart_days = optional(number, 7)
    kms_key_name                    = optional(string)
  }))
  default  = []
  nullable = false

  validation {
    condition = alltrue([
      for b in var.buckets :
      can(regex("^[a-z0-9]([a-z0-9.-]{1,61}[a-z0-9])?$", b.name)) &&
      contains(["GOVERNANCE", "COMPLIANCE"], b.default_retention_mode) &&
      b.abort_incomplete_multipart_days >= 1 && b.abort_incomplete_multipart_days <= 3650 &&
      (b.default_retention_days == null ? true : b.default_retention_days >= 1) &&
      (!b.lock_bucket_retention_policy || (b.object_lock_enabled && b.default_retention_days != null && b.default_retention_mode == "COMPLIANCE" && !var.enable_staging_lifecycle_rule))
    ])
    error_message = "Each S3 bucket name must be 3-63 chars; default_retention_mode must be GOVERNANCE or COMPLIANCE; abort_incomplete_multipart_days must be 1..3650; lock_bucket_retention_policy = true requires object_lock_enabled = true, default_retention_days >= 1, default_retention_mode = \"COMPLIANCE\", and enable_staging_lifecycle_rule = false."
  }
}

variable "enable_sts_broker" {
  description = "Enables the embedded AWS STS AssumeRole/AssumeRoleWithWebIdentity endpoint on aws-s3-advanced."
  type        = bool
  default     = true
  nullable    = false
}

variable "staging_prefix" {
  description = "GCS prefix used for uncommitted S3 multipart upload staging parts (cleaned via bucket lifecycle rule)."
  type        = string
  default     = "_bridge_staging/"
  nullable    = false
}

variable "enable_staging_lifecycle_rule" {
  description = "When true, attaches a GCS lifecycle Delete rule on staging_prefix to abort/clean stale MPU parts."
  type        = bool
  default     = true
  nullable    = false
}

variable "bridge_image_registry" {
  description = "OCI image registry prefix for the bridge container image."
  type        = string
  default     = "ghcr.io/mdhedley/cloud-migration-bridges"
  nullable    = false
}

variable "audit_log_raw_keys" {
  description = "When true, logs raw S3 object keys in Layer 4 audit events (default false logs salted SHA-256 hashes)."
  type        = bool
  default     = false
  nullable    = false
}

variable "audit_read_sample_rate" {
  description = "Read sampling rate in [0.0, 1.0] for Layer 4 audit logs."
  type        = number
  default     = 0
  nullable    = false
}

variable "ubla_enabled" {
  description = "When true (default), enforces GCS Uniform Bucket-Level Access (S3_UBLA_ENABLED=true) and strict non-uniform ACL rejection."
  type        = bool
  default     = true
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

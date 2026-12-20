# =============================================================================
# Canonical 18 Inputs
# =============================================================================

variable "project_id" {
  description = "Target GCP Project ID hosting Secret Manager secrets, Cloud KMS key rings/crypto keys, audit sinks, IAM bindings, and optional internal Cloud Run service."
  type        = string
  nullable    = false

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,28}[a-z0-9]$", var.project_id))
    error_message = "project_id must be a non-empty lowercase GCP project ID matching ^[a-z][a-z0-9-]{1,28}[a-z0-9]$."
  }
}

variable "region" {
  description = "Primary GCP region (for example, us-central1) for Cloud KMS key rings, Cloud Run services, and backing resources."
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
  description = "Optional Cloud KMS CryptoKey resource ID used to seal stateless STS session keys and provide CMEK for Secret Manager secrets."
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
  description = "Backing GCP secrets/config/KMS profile: secret-manager-kms, secret-manager, or cloud-kms."
  type        = string
  default     = "secret-manager-kms"
  nullable    = false

  validation {
    condition     = contains(["secret-manager-kms", "secret-manager", "cloud-kms"], var.backend_profile)
    error_message = "backend_profile must be one of: \"secret-manager-kms\", \"secret-manager\", \"cloud-kms\"."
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
  description = "Pinned immutable OCI image tag or sha256 digest for the distroless secrets-config-kms container."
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

variable "secrets" {
  description = "Optional list of Secrets Manager / Key Vault secrets to provision in GCP Secret Manager."
  type = list(object({
    name                  = string
    replication_locations = optional(list(string), [])
    kms_key_name          = optional(string)
    labels                = optional(map(string), {})
  }))
  default  = []
  nullable = false

  validation {
    condition     = alltrue([for s in var.secrets : trimspace(s.name) != ""])
    error_message = "Each secret must have a non-empty name."
  }
}

variable "ssm_parameters" {
  description = "Optional list of AWS SSM Parameter Store parameters backed in GCP Secret Manager."
  type = list(object({
    name         = string
    kms_key_name = optional(string)
  }))
  default  = []
  nullable = false

  validation {
    condition     = alltrue([for p in var.ssm_parameters : trimspace(p.name) != ""])
    error_message = "Each SSM parameter must have a non-empty name."
  }
}

variable "kms_key_ring_name" {
  description = "Optional Cloud KMS KeyRing name provisioned when kms_keys is non-empty."
  type        = string
  default     = null
}

variable "kms_keys" {
  description = "Optional list of Cloud KMS CryptoKeys provisioned for AWS KMS / Azure Key Vault Keys."
  type = list(object({
    name             = string
    purpose          = optional(string, "ENCRYPT_DECRYPT")
    algorithm        = optional(string, "GOOGLE_SYMMETRIC_ENCRYPTION")
    rotation_period  = optional(string, "7776000s")
    protection_level = optional(string, "SOFTWARE")
  }))
  default  = []
  nullable = false

  validation {
    condition = alltrue([
      for k in var.kms_keys :
      can(regex("^[a-zA-Z0-9_-]{1,63}$", k.name)) &&
      contains(["ENCRYPT_DECRYPT", "ASYMMETRIC_SIGN", "ASYMMETRIC_DECRYPT", "MAC"], k.purpose)
    ])
    error_message = "Each KMS key name must match ^[a-zA-Z0-9_-]{1,63}$ and purpose must be ENCRYPT_DECRYPT, ASYMMETRIC_SIGN, ASYMMETRIC_DECRYPT, or MAC."
  }
}

variable "enable_sts_broker" {
  description = "Enables the embedded AWS STS AssumeRole/AssumeRoleWithWebIdentity endpoint on secrets-config-kms."
  type        = bool
  default     = true
  nullable    = false
}

variable "cache_ttl_seconds" {
  description = "TTL in seconds (0-3600) for the HMAC-partitioned caller-principal secret/config cache."
  type        = number
  default     = 60
  nullable    = false

  validation {
    condition     = var.cache_ttl_seconds >= 0 && var.cache_ttl_seconds <= 3600 && floor(var.cache_ttl_seconds) == var.cache_ttl_seconds
    error_message = "cache_ttl_seconds must be an integer between 0 and 3600."
  }
}

variable "bridge_image_registry" {
  description = "OCI image registry prefix for the bridge container image."
  type        = string
  default     = "ghcr.io/mdhedley/cloud-migration-bridges"
  nullable    = false
}

variable "audit_log_raw_keys" {
  description = "When true, logs raw secret/parameter/key names in Layer 4 audit events (default false logs salted SHA-256 hashes)."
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

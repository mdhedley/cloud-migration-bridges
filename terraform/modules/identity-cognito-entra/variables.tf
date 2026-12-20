# =============================================================================
# Canonical 18 Inputs
# =============================================================================

variable "project_id" {
  description = "Target GCP Project ID hosting Identity Platform, optional Firestore claims-overflow storage, audit sinks, IAM bindings, and optional internal Cloud Run services."
  type        = string
  nullable    = false

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,28}[a-z0-9]$", var.project_id))
    error_message = "project_id must be a non-empty lowercase GCP project ID matching ^[a-z][a-z0-9-]{1,28}[a-z0-9]$."
  }
}

variable "region" {
  description = "Primary GCP region (for example, us-central1) for Cloud Run services and optional backing resources."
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
    error_message = "Invalid security configuration: auth_mode \"WORKLOAD_PASSTHROUGH\" is strictly forbidden with deployment_topology \"cloud_run_internal\"."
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
  description = "Optional Cloud KMS CryptoKey resource ID used to seal stateless AWS STS session tokens."
  type        = string
  default     = null
}

variable "audit_profile" {
  description = "Cloud Audit Logs & Layer 4 bridge.audit.v1 profile: compliance_strict (default for identity), mutations_and_denials, or minimal."
  type        = string
  default     = "compliance_strict"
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
  description = "Backing GCP profile: identity-platform-multi-tenant or identity-platform-firestore-claims-overflow."
  type        = string
  default     = "identity-platform-multi-tenant"
  nullable    = false

  validation {
    condition     = contains(["identity-platform-multi-tenant", "identity-platform-firestore-claims-overflow"], var.backend_profile)
    error_message = "backend_profile must be one of: \"identity-platform-multi-tenant\", \"identity-platform-firestore-claims-overflow\"."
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
  description = "Optional existing workload GCP Service Account email granted least-privilege Identity Platform (and conditional Firestore claims-overflow) IAM bindings."
  type        = string
  default     = null
}

variable "bridge_image_tag" {
  description = "Pinned immutable OCI image tag or sha256 digest for the distroless identity-cognito-entra container."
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
# _shared Pass-Through & Identity Bridge-Specific Inputs
# =============================================================================

variable "bridge_image_registry" {
  description = "OCI image registry prefix for the bridge container image."
  type        = string
  default     = "ghcr.io/mdhedley/cloud-migration-bridges"
  nullable    = false
}

variable "listen_port" {
  description = "Optional override for the bridge HTTP listen port (defaults to 8094 from _shared port map)."
  type        = number
  default     = null
}

variable "enable_immutable_audit_sink" {
  description = "When true and audit_profile != minimal, provisions the Cloud Logging audit bucket and sink."
  type        = bool
  default     = true
  nullable    = false
}

variable "allow_destructive_dev" {
  description = "Enables ALLOW_DESTRUCTIVE_DEV=true for ephemeral dev teardown."
  type        = bool
  default     = false
  nullable    = false
}

variable "audit_log_raw_keys" {
  description = "When true, logs raw identifiers in Layer 4 audit events."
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

variable "oidc_audiences" {
  description = "Optional list of accepted OIDC aud claim values."
  type        = list(string)
  default     = []
  nullable    = false
}

variable "direct_path_enabled" {
  description = "When true, sets GOOGLE_CLOUD_ENABLE_DIRECT_PATH_XDS=true."
  type        = bool
  default     = false
  nullable    = false
}

variable "enable_sts_broker" {
  description = "Enables the built-in AWS STS AssumeRole/AssumeRoleWithWebIdentity endpoint on :8094."
  type        = bool
  default     = true
  nullable    = false
}

variable "enable_entra_oidc_adapter" {
  description = "Enables the Microsoft Entra External ID / B2C OIDC discovery and OAuth2 token/userInfo adapter on :8094."
  type        = bool
  default     = true
  nullable    = false
}

variable "enable_claims_overflow_store" {
  description = "When true (or when backend_profile == identity-platform-firestore-claims-overflow), configures Firestore _bridge_idp_claims overflow persistence and grants scoped roles/datastore.user."
  type        = bool
  default     = false
  nullable    = false
}

variable "firestore_database_id" {
  description = "Firestore database ID used for >1,000B claims_overflow storage and group reverse-index."
  type        = string
  default     = "(default)"
  nullable    = false
}

variable "claims_overflow_collection" {
  description = "Firestore collection name storing untruncated >1,000B custom claims payloads."
  type        = string
  default     = "_bridge_idp_claims"
  nullable    = false
}

variable "claims_overflow_max_bytes" {
  description = "Compact UTF-8 JSON byte budget (<= 950 to stay safely below Identity Platform's 1,000-byte ceiling)."
  type        = number
  default     = 950
  nullable    = false

  validation {
    condition     = var.claims_overflow_max_bytes >= 256 && var.claims_overflow_max_bytes <= 950 && floor(var.claims_overflow_max_bytes) == var.claims_overflow_max_bytes
    error_message = "claims_overflow_max_bytes must be an integer between 256 and 950 (below Identity Platform's 1,000-byte hard ceiling)."
  }
}

variable "enable_admin_mutations" {
  description = "When true (or auto_provision_dev = true), grants roles/identityplatform.admin for Admin* user mutations; default false grants least-privilege roles/identityplatform.viewer."
  type        = bool
  default     = false
  nullable    = false
}

variable "manage_identity_platform_config" {
  description = "When true, manages google_identity_platform_config project-level settings."
  type        = bool
  default     = true
  nullable    = false
}

variable "allow_tenants" {
  description = "Enables multi-tenancy on google_identity_platform_config."
  type        = bool
  default     = true
  nullable    = false
}

variable "authorized_domains" {
  description = "Authorized domains configured on google_identity_platform_config."
  type        = list(string)
  default     = ["localhost"]
  nullable    = false
}

variable "blocking_before_sign_in_uri" {
  description = "Optional HTTPS Cloud Run / Blocking Function URI invoked for Identity Platform beforeSignIn."
  type        = string
  default     = null
}

variable "blocking_before_create_uri" {
  description = "Optional HTTPS Cloud Run / Blocking Function URI invoked for Identity Platform beforeCreate."
  type        = string
  default     = null
}

variable "tenants" {
  description = "Map of Identity Platform tenants to provision (mapped from Cognito User Pools or Entra B2C tenants)."
  type = map(object({
    display_name             = string
    allow_password_signup    = optional(bool, true)
    enable_email_link_signin = optional(bool, false)
    disable_auth             = optional(bool, false)
  }))
  default  = {}
  nullable = false
}

variable "oidc_idp_configs" {
  description = "Map of inbound OIDC Identity Provider configurations for Identity Platform. Supply client secrets via the sensitive oidc_idp_client_secrets map keyed by the same map key."
  type = map(object({
    client_id              = string
    issuer                 = string
    display_name           = optional(string)
    enabled                = optional(bool, true)
    response_type_id_token = optional(bool, true)
    response_type_code     = optional(bool, false)
  }))
  default  = {}
  nullable = false
}

variable "oidc_idp_client_secrets" {
  description = "Sensitive map of OIDC client secrets keyed by oidc_idp_configs map key. Keep separate from oidc_idp_configs so secrets are masked in Terraform plan/apply output."
  type        = map(string)
  default     = {}
  nullable    = false
  sensitive   = true
}

variable "saml_idp_configs" {
  description = "Map of inbound SAML Identity Provider configurations for Identity Platform."
  type = map(object({
    display_name     = optional(string)
    enabled          = optional(bool, true)
    idp_entity_id    = string
    sso_url          = string
    sp_entity_id     = string
    callback_uri     = string
    idp_certificates = list(string)
  }))
  default  = {}
  nullable = false
}

variable "enable_data_access_audit_logs" {
  description = "When true and audit_profile != minimal, enables Data Access Audit Logs for identitytoolkit.googleapis.com, run.googleapis.com, and (when enabled) firestore.googleapis.com."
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

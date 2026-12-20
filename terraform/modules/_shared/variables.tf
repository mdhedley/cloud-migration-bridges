# =============================================================================
# Canonical 18 Inputs (Uniform Across All Composable Bridge Modules)
# =============================================================================

variable "project_id" {
  description = "Target GCP Project ID hosting backing resources, audit sinks, IAM bindings, and optional internal Cloud Run services."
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
  description = "Bridge deployment topology: sidecar_spec (Cloud Run multi-container & GKE 1.29+ native sidecar), cloud_run_internal (VPC-internal standalone Cloud Run service), or resources_only (Stage 2/3 sidecar retirement)."
  type        = string
  default     = "sidecar_spec"
  nullable    = false

  validation {
    condition     = contains(["sidecar_spec", "cloud_run_internal", "resources_only"], var.deployment_topology)
    error_message = "deployment_topology must be one of: \"sidecar_spec\", \"cloud_run_internal\", \"resources_only\"."
  }
}

variable "auth_mode" {
  description = "3-mode cryptographic caller identity: FEDERATED_PRINCIPAL (default: JWKS/OIDC + AWS STS SigV4 -> GCP WIF), VERIFIED_HMAC_MAPPING (Secret Manager HMAC + SA impersonation), or WORKLOAD_PASSTHROUGH (127.0.0.1 loopback headless workers only)."
  type        = string
  default     = "FEDERATED_PRINCIPAL"
  nullable    = false

  validation {
    condition     = contains(["FEDERATED_PRINCIPAL", "VERIFIED_HMAC_MAPPING", "WORKLOAD_PASSTHROUGH"], var.auth_mode)
    error_message = "auth_mode must be one of: \"FEDERATED_PRINCIPAL\", \"VERIFIED_HMAC_MAPPING\", \"WORKLOAD_PASSTHROUGH\"."
  }

  validation {
    condition     = !(var.deployment_topology == "cloud_run_internal" && var.auth_mode == "WORKLOAD_PASSTHROUGH")
    error_message = "Invalid security configuration: auth_mode \"WORKLOAD_PASSTHROUGH\" is strictly forbidden with deployment_topology \"cloud_run_internal\" because non-loopback passthrough disables caller attribution; use \"FEDERATED_PRINCIPAL\" or \"VERIFIED_HMAC_MAPPING\"."
  }
}

variable "workforce_identity_pool_id" {
  description = "Optional GCP Workforce Identity Pool ID for FEDERATED_PRINCIPAL RFC 8693 token exchange and principalSubject Cloud Audit Logs attribution."
  type        = string
  default     = null

  validation {
    condition     = var.workforce_identity_pool_id == null ? true : try(can(regex("^(//iam\\.googleapis\\.com/)?locations/[a-z0-9-]+/workforcePools/[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$", var.workforce_identity_pool_id)), false)
    error_message = "workforce_identity_pool_id must be null or a valid GCP Workforce Identity Pool path (for example, locations/global/workforcePools/<pool-id> or //iam.googleapis.com/locations/global/workforcePools/<pool-id>)."
  }
}

variable "oidc_jwks_uri" {
  description = "Optional upstream IdP (Entra ID / Okta / Cognito) HTTPS OIDC JWKS URI for verifying Bearer JWTs, AWS STS WebIdentityToken, and X-Bridge-Actor-Token."
  type        = string
  default     = null

  validation {
    condition     = var.oidc_jwks_uri == null ? true : try(can(regex("^https://[^\\s/]+(/\\S*)?$", var.oidc_jwks_uri)), false)
    error_message = "oidc_jwks_uri must be null or a valid https:// URI without whitespace or newlines."
  }
}

variable "oidc_issuer" {
  description = "Optional expected HTTPS OIDC issuer (iss) URL for incoming JWT verification."
  type        = string
  default     = null

  validation {
    condition     = var.oidc_issuer == null ? true : try(can(regex("^https://[^\\s/]+(/\\S*)?$", var.oidc_issuer)), false)
    error_message = "oidc_issuer must be null or a valid https:// URI without whitespace or newlines."
  }
}

variable "sts_session_kms_key_id" {
  description = "Optional Cloud KMS CryptoKey resource ID used to seal stateless AWS STS X-Amz-Security-Token AEAD envelopes and Azure User-Delegation SAS keys across replicas."
  type        = string
  default     = null

  validation {
    condition     = var.sts_session_kms_key_id == null ? true : try(trimspace(var.sts_session_kms_key_id) != "" && !can(regex("[\\s\"'\\\\]", var.sts_session_kms_key_id)), false)
    error_message = "sts_session_kms_key_id must be null or a non-blank Cloud KMS CryptoKey resource ID without whitespace, quotes, or backslashes."
  }
}

variable "audit_profile" {
  description = "Cloud Audit Logs & Layer 4 bridge.audit.v1 profile: mutations_and_denials (default), compliance_strict (DATA_READ+DATA_WRITE and locked retention bucket), or minimal."
  type        = string
  default     = "mutations_and_denials"
  nullable    = false

  validation {
    condition     = contains(["mutations_and_denials", "compliance_strict", "minimal"], var.audit_profile)
    error_message = "audit_profile must be one of: \"mutations_and_denials\", \"compliance_strict\", \"minimal\"."
  }
}

variable "immutable_audit_retention_days" {
  description = "Retention period in days (1-3650; for example, 2555 for 7-year HIPAA/FinServ compliance) for the Cloud Logging audit bucket (locked when audit_profile is compliance_strict)."
  type        = number
  default     = 365
  nullable    = false

  validation {
    condition     = var.immutable_audit_retention_days >= 1 && var.immutable_audit_retention_days <= 3650 && floor(var.immutable_audit_retention_days) == var.immutable_audit_retention_days
    error_message = "immutable_audit_retention_days must be an integer retention period between 1 and 3650 days (required for Cloud Logging audit buckets and compliance_strict locked retention)."
  }
}

variable "backend_profile" {
  description = "Canonical kebab-case GCP backend profile identifier (for example, firestore-native, cloud-spanner, cloud-bigtable, pubsub, eventarc-advanced, gcs)."
  type        = string
  default     = "firestore-native"
  nullable    = false

  validation {
    condition     = can(regex("^[a-z0-9]+(-[a-z0-9]+)*$", var.backend_profile))
    error_message = "backend_profile must be a canonical lowercase kebab-case identifier (matching ^[a-z0-9]+(-[a-z0-9]+)*$)."
  }
}

variable "schema_mode" {
  description = "Data and message representation mode: BILINGUAL_NATIVE (default concurrent Stage 1/2/3 interoperability) or STRICT_ENVELOPE (opt-in lossless source metadata envelope)."
  type        = string
  default     = "BILINGUAL_NATIVE"
  nullable    = false

  validation {
    condition     = contains(["BILINGUAL_NATIVE", "STRICT_ENVELOPE"], var.schema_mode)
    error_message = "schema_mode must be one of: \"BILINGUAL_NATIVE\", \"STRICT_ENVELOPE\"."
  }
}

variable "auto_provision_dev" {
  description = "Enables AUTO_PROVISION_DEV=true for non-production/emulator environments. Must remain false in production where Terraform owns DDL."
  type        = bool
  default     = false
  nullable    = false
}

variable "workload_sa_email" {
  description = "Existing workload GCP Service Account email granted least-privilege IAM bindings and attached to standalone Cloud Run services. Required when deployment_topology is cloud_run_internal."
  type        = string
  default     = null

  validation {
    condition     = var.workload_sa_email == null ? true : try(can(regex("^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\.[a-zA-Z]{2,}$", var.workload_sa_email)), false)
    error_message = "workload_sa_email must be null or a valid GCP Service Account email address."
  }

  validation {
    condition     = var.deployment_topology != "cloud_run_internal" || try(trimspace(var.workload_sa_email) != "", false)
    error_message = "workload_sa_email is required when deployment_topology is \"cloud_run_internal\" so the Cloud Run service never falls back to the default Compute Engine service account."
  }
}

variable "bridge_image_tag" {
  description = "Pinned immutable OCI image tag (for example, v0.5.1), lowercase sha256 digest (@sha256:<64-hex> or sha256:<64-hex>), or pinned tag@sha256:<64-hex> reference for the distroless Go bridge container. Floating 'latest' is rejected."
  type        = string
  default     = "v0.5.1"
  nullable    = false

  validation {
    condition = (
      (
        can(regex("^[A-Za-z0-9_][A-Za-z0-9._-]{0,127}$", var.bridge_image_tag)) &&
        lower(var.bridge_image_tag) != "latest"
      ) ||
      can(regex("^@?sha256:[a-f0-9]{64}$", var.bridge_image_tag)) ||
      (
        can(regex("^[A-Za-z0-9_][A-Za-z0-9._-]{0,127}@sha256:[a-f0-9]{64}$", var.bridge_image_tag)) &&
        !startswith(lower(var.bridge_image_tag), "latest@")
      )
    )
    error_message = "bridge_image_tag must be a pinned OCI tag (not \"latest\"), a lowercase sha256 digest (@sha256:<64-hex> or sha256:<64-hex>), or a pinned tag@sha256:<64-hex> reference."
  }
}

variable "vpc_network_id" {
  description = "VPC network resource ID required when deployment_topology is cloud_run_internal for Direct VPC Egress."
  type        = string
  default     = null

  validation {
    condition     = var.deployment_topology != "cloud_run_internal" || try(trimspace(var.vpc_network_id) != "", false)
    error_message = "vpc_network_id is required and must be a non-empty VPC network ID when deployment_topology is \"cloud_run_internal\"."
  }

  validation {
    condition     = var.vpc_network_id == null ? true : try(trimspace(var.vpc_network_id) != "" && !can(regex("[\\s\"'\\\\]", var.vpc_network_id)), false)
    error_message = "vpc_network_id must be null or a non-blank VPC network resource ID without whitespace, quotes, or backslashes."
  }
}

variable "labels" {
  description = "User GCP resource labels applied to all managed resources for FinOps attribution (max 60 user labels to leave room for 4 managed labels under GCP's 64-label limit)."
  type        = map(string)
  default     = {}
  nullable    = false

  validation {
    condition = length(var.labels) <= 60 && alltrue([
      for k, v in var.labels : can(regex("^[a-z][a-z0-9_-]{0,62}$", k)) && can(regex("^[a-z0-9_-]{0,63}$", v))
    ])
    error_message = "labels may contain at most 60 entries; keys must match ^[a-z][a-z0-9_-]{0,62}$ and values must match ^[a-z0-9_-]{0,63}$."
  }
}

# =============================================================================
# Optional Bridge-Composition Inputs (Sane Defaults for Waves 1-4 Modules)
# =============================================================================

variable "bridge_slug" {
  description = "Canonical bridge slug (for example, aws-dynamodb, aws-sqs-sns, azure-blob-storage). Drives D-5 default port lookup, OCI image path, container name, and labels."
  type        = string
  default     = "bridge-core"
  nullable    = false

  validation {
    condition     = can(regex("^[a-z]([a-z0-9-]{0,39}[a-z0-9])?$", var.bridge_slug))
    error_message = "bridge_slug must start with a lowercase letter, end with a lowercase letter or digit, and contain only lowercase letters, digits, and hyphens (max 41 chars)."
  }
}

variable "source_cloud" {
  description = "Source cloud ecosystem (aws, azure, or multi-cloud). Controls whether synthetic loopback AWS SDK placeholders are emitted under sidecar_spec + WORKLOAD_PASSTHROUGH."
  type        = string
  default     = "aws"
  nullable    = false

  validation {
    condition     = contains(["aws", "azure", "multi-cloud"], var.source_cloud)
    error_message = "source_cloud must be one of: \"aws\", \"azure\", \"multi-cloud\"."
  }
}

variable "bridge_image_registry" {
  description = "Container image registry prefix used to construct the distroless bridge container image URI."
  type        = string
  default     = "ghcr.io/mdhedley/cloud-migration-bridges"
  nullable    = false

  validation {
    condition     = can(regex("^[a-z0-9]([a-z0-9.-]*[a-z0-9])?(:[0-9]{1,5})?(/[a-z0-9][a-z0-9._-]*[a-z0-9]|/[a-z0-9])*$", var.bridge_image_registry))
    error_message = "bridge_image_registry must be a valid lowercase OCI registry prefix without whitespace, newlines, or trailing slash."
  }
}

variable "listen_port" {
  description = "Optional override for the bridge HTTP listen port (1024-65535). When null, resolves from the D-5 non-overlapping port map."
  type        = number
  default     = null

  validation {
    condition     = var.listen_port == null ? true : try(var.listen_port >= 1024 && var.listen_port <= 65535 && floor(var.listen_port) == var.listen_port, false)
    error_message = "listen_port must be null or an integer TCP port between 1024 and 65535."
  }
}

variable "amqp_tcp_port" {
  description = "Optional secondary AMQP 1.0 TCP loopback port (for example, 5672 for azure-servicebus-queues or 5673 for azure-eventhubs) exposed on sidecars and wired to AMQP_TCP_ADDR."
  type        = number
  default     = null

  validation {
    condition     = var.amqp_tcp_port == null ? true : try(var.amqp_tcp_port >= 1024 && var.amqp_tcp_port <= 65535 && floor(var.amqp_tcp_port) == var.amqp_tcp_port, false)
    error_message = "amqp_tcp_port must be null or an integer TCP port between 1024 and 65535."
  }
}

variable "extra_env_vars" {
  description = "Additional bridge-specific runtime environment variables merged into the bridge container (security guardrails and _shared-managed identity/network keys always take precedence)."
  type        = map(string)
  default     = {}
  nullable    = false

  validation {
    condition     = alltrue([for k, v in var.extra_env_vars : try(v != null && can(regex("^[A-Za-z_][A-Za-z0-9_]*$", k)), false)])
    error_message = "extra_env_vars keys must match ^[A-Za-z_][A-Za-z0-9_]*$ and values must not be null."
  }
}

variable "app_env_var_keys" {
  description = "List of application SDK endpoint environment variable names (for example, [\"AWS_ENDPOINT_URL_DYNAMODB\", \"AWS_ENDPOINT_URL_STS\"]) populated with the bridge endpoint URL."
  type        = list(string)
  default     = []
  nullable    = false

  validation {
    condition     = alltrue([for k in var.app_env_var_keys : try(k != null && can(regex("^[A-Za-z_][A-Za-z0-9_]*$", k)), false)])
    error_message = "app_env_var_keys must contain only non-null environment variable names matching ^[A-Za-z_][A-Za-z0-9_]*$."
  }
}

variable "app_endpoint_env_vars" {
  description = "Map of application environment variables where any \"__BRIDGE_ENDPOINT__\" token is substituted with the active bridge URL."
  type        = map(string)
  default     = {}
  nullable    = false

  validation {
    condition     = alltrue([for k, v in var.app_endpoint_env_vars : try(v != null && can(regex("^[A-Za-z_][A-Za-z0-9_]*$", k)), false)])
    error_message = "app_endpoint_env_vars keys must match ^[A-Za-z_][A-Za-z0-9_]*$ and values must not be null."
  }
}

variable "extra_app_env_vars" {
  description = "Additional application environment variables merged into output.app_env_vars."
  type        = map(string)
  default     = {}
  nullable    = false

  validation {
    condition     = alltrue([for k, v in var.extra_app_env_vars : try(v != null && can(regex("^[A-Za-z_][A-Za-z0-9_]*$", k)), false)])
    error_message = "extra_app_env_vars keys must match ^[A-Za-z_][A-Za-z0-9_]*$ and values must not be null."
  }
}

variable "gcp_resource_ids" {
  description = "Map of backing GCP resource IDs provisioned by the composing bridge module and merged with _shared resource IDs."
  type        = map(string)
  default     = {}
  nullable    = false

  validation {
    condition     = alltrue([for k, v in var.gcp_resource_ids : try(v != null && trimspace(k) != "" && !can(regex("\\s", k)), false)])
    error_message = "gcp_resource_ids keys must be non-empty without whitespace and values must not be null."
  }
}

variable "stage2_extra_config" {
  description = "Bridge-specific metadata merged into output.stage2_sdk_config.extra for Stage 2 SDK initialization."
  type        = map(any)
  default     = {}
  nullable    = false
}

variable "enable_pubsub_seek_role" {
  description = "When true, creates a least-privilege custom IAM role granting pubsub.subscriptions.consume and pubsub.subscriptions.get (GCP IAM uses pubsub.subscriptions.consume for timestamp-based Seek)."
  type        = bool
  default     = false
  nullable    = false
}

variable "pubsub_seek_role_id" {
  description = "Optional explicit role_id override for the custom Pub/Sub Seek IAM role (must match ^[a-zA-Z0-9_.]{3,64}$)."
  type        = string
  default     = null

  validation {
    condition     = var.pubsub_seek_role_id == null ? true : try(can(regex("^[a-zA-Z0-9_.]{3,64}$", var.pubsub_seek_role_id)), false)
    error_message = "pubsub_seek_role_id must be null or match ^[a-zA-Z0-9_.]{3,64}$ (GCP custom role IDs cannot contain hyphens)."
  }
}

variable "pubsub_seek_subscription_ids" {
  description = "Optional list of Pub/Sub subscription names or full resource IDs on which to bind the custom Pub/Sub Seek IAM role for workload_sa_email (supports unknown-at-plan sibling resource .id attributes)."
  type        = list(string)
  default     = []
  nullable    = false

  validation {
    condition     = alltrue([for s in var.pubsub_seek_subscription_ids : try(s != null && can(regex("^[A-Za-z0-9._~+%:/-]+$", s)), false)])
    error_message = "pubsub_seek_subscription_ids must contain only non-null, non-empty Pub/Sub subscription identifiers without whitespace or newlines."
  }

  validation {
    condition     = length(distinct(var.pubsub_seek_subscription_ids)) == length(var.pubsub_seek_subscription_ids)
    error_message = "pubsub_seek_subscription_ids must not contain duplicate subscription identifiers."
  }
}

variable "allow_destructive_dev" {
  description = "Enables ALLOW_DESTRUCTIVE_DEV=true for ephemeral dev/emulator teardown. Requires auto_provision_dev = true."
  type        = bool
  default     = false
  nullable    = false

  validation {
    condition     = !(var.allow_destructive_dev && !var.auto_provision_dev)
    error_message = "allow_destructive_dev cannot be true unless auto_provision_dev is also true."
  }
}

variable "audit_log_raw_keys" {
  description = "When true, wires AUDIT_LOG_RAW_KEYS=true (default false emits salted SHA-256 keyHash to prevent PII/PHI leakage)."
  type        = bool
  default     = false
  nullable    = false
}

variable "audit_read_sample_rate" {
  description = "Sampling rate in [0.0, 1.0] wired to AUDIT_READ_SAMPLE_RATE for Layer 4 bridge.audit.v1 read logs."
  type        = number
  default     = 0
  nullable    = false

  validation {
    condition     = var.audit_read_sample_rate >= 0 && var.audit_read_sample_rate <= 1
    error_message = "audit_read_sample_rate must be between 0.0 and 1.0 inclusive."
  }
}

variable "audit_log_bucket_location" {
  description = "Location for the Cloud Logging audit bucket (for example, global or a GCP region)."
  type        = string
  default     = "global"
  nullable    = false

  validation {
    condition     = can(regex("^[a-z0-9]+(-[a-z0-9]+)*$", var.audit_log_bucket_location))
    error_message = "audit_log_bucket_location must be a valid lowercase GCP Cloud Logging location (for example, global, us, eu, or us-central1)."
  }
}

variable "enable_immutable_audit_sink" {
  description = "When true and audit_profile != minimal, provisions the Cloud Logging audit bucket, sink, and bucketWriter IAM binding for bridge.audit.v1 logs."
  type        = bool
  default     = true
  nullable    = false
}

variable "audit_config_services" {
  description = "Optional list of GCP API service names (for example, [\"storage.googleapis.com\"]) for google_project_iam_audit_config Data Access Audit Logs when audit_profile != minimal."
  type        = list(string)
  default     = []
  nullable    = false

  validation {
    condition     = alltrue([for s in var.audit_config_services : try(s != null && (s == "allServices" || can(regex("^[a-z0-9-]+(\\.[a-z0-9-]+)+$", s))), false)])
    error_message = "audit_config_services must contain only \"allServices\" or valid lowercase GCP API service names (for example, storage.googleapis.com)."
  }
}

variable "manage_project_iam_audit_config" {
  description = "When true (default), manages authoritative google_project_iam_audit_config resources for audit_config_services. Set false on secondary bridge modules sharing one GCP project to avoid clobbering another module's audit configuration."
  type        = bool
  default     = true
  nullable    = false
}

variable "enable_kms_sts_iam" {
  description = "Controls roles/cloudkms.cryptoKeyEncrypterDecrypter IAM binding on sts_session_kms_key_id under FEDERATED_PRINCIPAL. null (default) auto-detects from statically known sts_session_kms_key_id and workload_sa_email; true explicitly creates the binding (enables single-apply composition with unknown-at-plan sibling KMS/SA resources, enforcing non-null via lifecycle precondition); false skips creation without inspecting unknown attributes."
  type        = bool
  default     = null
}

variable "enable_audit_log_writer_iam" {
  description = "Controls roles/logging.logWriter IAM binding for workload_sa_email when audit_profile != minimal. null (default) auto-detects from statically known workload_sa_email; true explicitly creates the binding (enables single-apply composition with an unknown-at-plan sibling SA resource, enforcing non-null via lifecycle precondition); false skips creation without inspecting unknown attributes."
  type        = bool
  default     = null
}

variable "enable_pubsub_seek_subscription_iam" {
  description = "Controls subscription-level custom Pub/Sub Seek IAM bindings for workload_sa_email when enable_pubsub_seek_role is true and pubsub_seek_subscription_ids is non-empty. null (default) auto-detects from statically known workload_sa_email; true explicitly creates one binding per subscription (enables single-apply composition with an unknown-at-plan sibling SA resource, enforcing non-null via lifecycle precondition); false skips creation without inspecting unknown attributes."
  type        = bool
  default     = null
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

variable "oidc_audiences" {
  description = "Optional list of accepted OIDC aud claim values comma-joined into OIDC_AUDIENCE."
  type        = list(string)
  default     = []
  nullable    = false

  validation {
    condition     = alltrue([for a in var.oidc_audiences : try(a != null && trimspace(a) != "" && !can(regex("[,\\s]", a)), false)])
    error_message = "oidc_audiences must contain only non-null, non-empty strings without commas or whitespace."
  }
}

variable "direct_path_enabled" {
  description = "When true, sets GOOGLE_CLOUD_ENABLE_DIRECT_PATH_XDS=true for gRPC DirectPath-xDS transport."
  type        = bool
  default     = false
  nullable    = false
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

variable "vpc_egress" {
  description = "Cloud Run Direct VPC Egress routing mode: PRIVATE_RANGES_ONLY (default) or ALL_TRAFFIC."
  type        = string
  default     = "PRIVATE_RANGES_ONLY"
  nullable    = false

  validation {
    condition     = contains(["PRIVATE_RANGES_ONLY", "ALL_TRAFFIC"], var.vpc_egress)
    error_message = "vpc_egress must be one of: \"PRIVATE_RANGES_ONLY\", \"ALL_TRAFFIC\"."
  }
}

variable "deletion_protection" {
  description = "Cloud Run v2 deletion_protection flag (default false for ephemeral/CI teardown; set true in production)."
  type        = bool
  default     = false
  nullable    = false
}

variable "enable_http2" {
  description = "When true, sets the Cloud Run container port name to h2c (HTTP/2 cleartext) instead of http1."
  type        = bool
  default     = false
  nullable    = false
}

variable "cloud_run_max_concurrency" {
  description = "Maximum concurrent requests per Cloud Run instance (use 1 for AWS Lambda single-concurrency safety)."
  type        = number
  default     = 80
  nullable    = false

  validation {
    condition     = var.cloud_run_max_concurrency >= 1 && var.cloud_run_max_concurrency <= 1000 && floor(var.cloud_run_max_concurrency) == var.cloud_run_max_concurrency
    error_message = "cloud_run_max_concurrency must be an integer between 1 and 1000."
  }
}

variable "min_instance_count" {
  description = "Minimum Cloud Run instance count (default 0 for FinOps scale-to-zero)."
  type        = number
  default     = 0
  nullable    = false

  validation {
    condition     = var.min_instance_count >= 0 && floor(var.min_instance_count) == var.min_instance_count
    error_message = "min_instance_count must be a non-negative integer."
  }
}

variable "max_instance_count" {
  description = "Maximum Cloud Run instance count."
  type        = number
  default     = 10
  nullable    = false

  validation {
    condition     = var.max_instance_count >= 1 && var.max_instance_count >= var.min_instance_count && floor(var.max_instance_count) == var.max_instance_count
    error_message = "max_instance_count must be an integer >= 1 and >= min_instance_count."
  }
}

variable "sidecar_cpu_limit" {
  description = "CPU limit for the bridge sidecar and Cloud Run internal container."
  type        = string
  default     = "1000m"
  nullable    = false

  validation {
    condition     = length(trimspace(var.sidecar_cpu_limit)) > 0
    error_message = "sidecar_cpu_limit must be a non-empty Kubernetes/Cloud Run CPU quantity."
  }
}

variable "sidecar_memory_limit" {
  description = "Memory limit for the bridge sidecar and Cloud Run internal container."
  type        = string
  default     = "256Mi"
  nullable    = false

  validation {
    condition     = length(trimspace(var.sidecar_memory_limit)) > 0
    error_message = "sidecar_memory_limit must be a non-empty Kubernetes/Cloud Run memory quantity."
  }
}

variable "sidecar_cpu_idle" {
  description = "Optional override for Cloud Run cpu_idle. When null, automatically resolves to false for streaming/lease-heartbeat bridges (aws-sqs-sns, azure-servicebus-queues, aws-kinesis, azure-eventhubs) and true otherwise."
  type        = bool
  default     = null
}

variable "sidecar_startup_cpu_boost" {
  description = "Enables Cloud Run startup_cpu_boost for sub-second bridge cold starts."
  type        = bool
  default     = true
  nullable    = false
}

variable "k8s_cpu_request" {
  description = "CPU request for the GKE 1.29+ native sidecar container."
  type        = string
  default     = "50m"
  nullable    = false

  validation {
    condition     = length(trimspace(var.k8s_cpu_request)) > 0
    error_message = "k8s_cpu_request must be a non-empty Kubernetes CPU quantity."
  }
}

variable "k8s_memory_request" {
  description = "Memory request for the GKE 1.29+ native sidecar container."
  type        = string
  default     = "64Mi"
  nullable    = false

  validation {
    condition     = length(trimspace(var.k8s_memory_request)) > 0
    error_message = "k8s_memory_request must be a non-empty Kubernetes memory quantity."
  }
}

variable "k8s_image_pull_policy" {
  description = "Kubernetes imagePullPolicy for the GKE 1.29+ native sidecar container."
  type        = string
  default     = "IfNotPresent"
  nullable    = false

  validation {
    condition     = contains(["Always", "IfNotPresent", "Never"], var.k8s_image_pull_policy)
    error_message = "k8s_image_pull_policy must be one of: \"Always\", \"IfNotPresent\", \"Never\"."
  }
}

# =============================================================================
# F36 Graceful Drain & Startup Probe Lifecycle Inputs
# =============================================================================

variable "shutdown_drain_delay" {
  description = "Optional graceful SIGTERM drain delay duration (BRIDGE_SHUTDOWN_DRAIN_DELAY) before closing the bridge listener. When null, resolves to \"5s\" for sidecar_spec, \"3s\" for cloud_run_internal, and \"0s\" for resources_only."
  type        = string
  default     = null

  validation {
    condition     = var.shutdown_drain_delay == null ? true : try(can(regex("^([0-9]+(\\.[0-9]+)?(ns|us|ms|s|m|h))+$", var.shutdown_drain_delay)), false)
    error_message = "shutdown_drain_delay must be null or a valid non-negative Go duration string (for example, \"5s\", \"3s\", or \"500ms\")."
  }
}

variable "shutdown_timeout" {
  description = "Maximum graceful shutdown timeout duration (BRIDGE_SHUTDOWN_TIMEOUT) before terminating in-flight requests and shutdown hooks."
  type        = string
  default     = "25s"
  nullable    = false

  validation {
    condition     = can(regex("^([0-9]+(\\.[0-9]+)?(ns|us|ms|s|m|h))+$", var.shutdown_timeout)) && !can(regex("^(0+(\\.0+)?(ns|us|ms|s|m|h))+$", var.shutdown_timeout))
    error_message = "shutdown_timeout must be a valid positive (non-zero) Go duration string (for example, \"25s\")."
  }
}

variable "startup_probe_period_seconds" {
  description = "Startup probe polling interval in seconds (1-300) for /healthz/ready on Cloud Run and GKE native sidecars."
  type        = number
  default     = 1
  nullable    = false

  validation {
    condition     = var.startup_probe_period_seconds >= 1 && var.startup_probe_period_seconds <= 300 && floor(var.startup_probe_period_seconds) == var.startup_probe_period_seconds
    error_message = "startup_probe_period_seconds must be an integer between 1 and 300."
  }
}

variable "k8s_termination_grace_period_seconds" {
  description = "Recommended Kubernetes Pod terminationGracePeriodSeconds (>= 1) for GKE 1.29+ native sidecar pods."
  type        = number
  default     = 30
  nullable    = false

  validation {
    condition     = var.k8s_termination_grace_period_seconds >= 1 && floor(var.k8s_termination_grace_period_seconds) == var.k8s_termination_grace_period_seconds
    error_message = "k8s_termination_grace_period_seconds must be an integer >= 1."
  }
}

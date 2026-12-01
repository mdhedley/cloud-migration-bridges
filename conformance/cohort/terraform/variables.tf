variable "project_id" {
  type        = string
  description = "Target GCP project ID for ephemeral Layer 3 cohort deployment."

  validation {
    condition     = length(trimspace(var.project_id)) > 0
    error_message = "project_id must be non-empty."
  }
}

variable "region" {
  type        = string
  default     = "us-central1"
  description = "Primary GCP region for ephemeral Layer 3 cohort resources."
}

variable "run_id" {
  type        = string
  description = "Unique ephemeral Layer 3 run identifier (lowercase alphanumeric and hyphens, 4..32 chars)."

  validation {
    condition     = can(regex("^[a-z0-9-]{4,32}$", var.run_id)) && !startswith(var.run_id, "-") && !endswith(var.run_id, "-")
    error_message = "run_id must match ^[a-z0-9-]{4,32}$ without leading or trailing hyphens."
  }
}

variable "expires_epoch" {
  type        = number
  description = "Numeric Unix epoch timestamp (seconds) after which ci-ttl-reaper may delete ephemeral resources."

  validation {
    condition     = var.expires_epoch > 0 && floor(var.expires_epoch) == var.expires_epoch
    error_message = "expires_epoch must be a positive integer Unix timestamp."
  }
}

variable "image_tag" {
  type        = string
  description = "Immutable container image tag or digest (never empty or 'latest')."

  validation {
    condition     = length(trimspace(var.image_tag)) > 0 && lower(trimspace(var.image_tag)) != "latest" && !endswith(lower(trimspace(var.image_tag)), ":latest")
    error_message = "image_tag must be non-empty and must never be 'latest'."
  }
}

variable "image_registry" {
  type        = string
  default     = "us-central1-docker.pkg.dev/gcp-migration-bridges-ci/bridge-ci-images"
  description = "Artifact Registry repository path for bridge container images."
}

variable "ci_train_sa_email" {
  type        = string
  description = "Service account email used by Cloud Run bridge services and granted roles/run.invoker."

  validation {
    condition     = can(regex("^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$", trimspace(var.ci_train_sa_email)))
    error_message = "ci_train_sa_email must be a valid service account email address."
  }
}

variable "sts_session_kms_key_id" {
  type        = string
  description = "Persistent Cloud KMS CryptoKey resource ID for STS AEAD session token sealing."

  validation {
    condition     = length(trimspace(var.sts_session_kms_key_id)) > 0
    error_message = "sts_session_kms_key_id must be non-empty."
  }
}

variable "cohort_test_kms_key_id" {
  type        = string
  default     = null
  description = "Optional persistent Cloud KMS CryptoKey resource ID used by secrets-config-kms cohort tests (defaults to bridge-cohort-test-key in bridge-ci-persistent-ring)."

  validation {
    condition     = var.cohort_test_kms_key_id == null ? true : length(trimspace(var.cohort_test_kms_key_id)) > 0
    error_message = "cohort_test_kms_key_id must be null or non-empty."
  }
}

variable "federated_pool_id" {
  type        = string
  description = "Persistent Workload Identity Pool ID for FEDERATED_PRINCIPAL audit attribution."

  validation {
    condition     = length(trimspace(var.federated_pool_id)) > 0
    error_message = "federated_pool_id must be non-empty."
  }
}

variable "active_bridges" {
  type = set(string)
  default = [
    "serverless-runtime-shims",
    "aws-dynamodb",
    "azure-cosmos-nosql",
    "aws-sqs-sns",
    "azure-servicebus-queues",
    "aws-eventbridge",
    "azure-eventgrid",
    "aws-kinesis",
    "azure-eventhubs",
    "azure-blob-storage",
    "aws-s3-advanced",
    "secrets-config-kms",
    "genai-bedrock-aoai",
    "workflows-stepfunctions",
    "identity-cognito-entra",
  ]
  description = "Set of canonical bridge slugs to deploy onto Cloud Run v2 for this cohort run."

  validation {
    condition = alltrue([
      for b in var.active_bridges : contains([
        "serverless-runtime-shims",
        "aws-dynamodb",
        "azure-cosmos-nosql",
        "aws-sqs-sns",
        "azure-servicebus-queues",
        "aws-eventbridge",
        "azure-eventgrid",
        "aws-kinesis",
        "azure-eventhubs",
        "azure-blob-storage",
        "aws-s3-advanced",
        "secrets-config-kms",
        "genai-bedrock-aoai",
        "workflows-stepfunctions",
        "identity-cognito-entra",
      ], b)
    ])
    error_message = "active_bridges must contain only canonical bridge slugs."
  }
}

variable "enable_bigtable" {
  type        = bool
  default     = false
  description = "When true, provisions a 1-node ephemeral Cloud Bigtable instance (toggled ONLY for the C-12 Bigtable window)."
}

variable "enable_tier2_resources" {
  type        = bool
  default     = false
  description = "When true, provisions optional Tier-2 backing GCP resources (requires Tier-2 APIs and runner permissions)."
}

variable "nosql_backend_profile" {
  type        = string
  default     = null
  description = "Optional BACKEND_PROFILE override for NoSQL bridges when enable_bigtable is false (e.g. FIRESTORE_ENTERPRISE or SPANNER)."

  validation {
    condition     = var.nosql_backend_profile == null ? true : contains(["FIRESTORE_ENTERPRISE", "SPANNER", "BIGTABLE"], var.nosql_backend_profile)
    error_message = "nosql_backend_profile must be null, FIRESTORE_ENTERPRISE, SPANNER, or BIGTABLE."
  }
}

variable "oidc_jwks_json" {
  type        = string
  default     = ""
  sensitive   = true
  description = "Optional inline JWKS JSON payload (e.g. per-run ephemeral RS256 public keyset) passed as OIDC_JWKS_JSON to Cloud Run bridges."
}

variable "oidc_jwks_uri" {
  type        = string
  default     = ""
  description = "Optional OIDC JWKS URI passed as OIDC_JWKS_URI to Cloud Run bridges."
}

variable "oidc_issuer" {
  type        = string
  default     = ""
  description = "Optional expected OIDC JWT issuer passed as OIDC_ISSUER to Cloud Run bridges."
}

variable "oidc_audience" {
  type        = string
  default     = ""
  description = "Optional comma-separated expected OIDC JWT audience(s) passed as OIDC_AUDIENCE to Cloud Run bridges."
}

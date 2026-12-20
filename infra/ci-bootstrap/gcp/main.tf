terraform {
  required_version = ">= 1.7.0"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = ">= 6.0.0"
    }
    google-beta = {
      source  = "hashicorp/google-beta"
      version = ">= 6.0.0"
    }
  }
}

variable "project_id" {
  type        = string
  description = "Dedicated isolated GCP project ID for cloud-migration-bridges CI (e.g., gcp-migration-bridges-ci)."
}

variable "billing_account_id" {
  type        = string
  description = "GCP Billing Account ID (XXXXXX-XXXXXX-XXXXXX) used to attach the $25/mo hard kill-switch budget."
}

variable "region" {
  type        = string
  default     = "us-central1"
  description = "Primary GCP region for ephemeral CI test trains."
}

variable "github_repo" {
  type        = string
  default     = "mdhedley/cloud-migration-bridges"
  description = "GitHub owner/repo allowed to federate via OIDC."
}

variable "github_repo_owner_id" {
  type        = string
  description = "Numeric GitHub repository owner ID pinned in the WIF OIDC attribute condition."

  validation {
    condition     = can(regex("^[0-9]+$", var.github_repo_owner_id))
    error_message = "github_repo_owner_id must be a non-empty numeric GitHub owner ID."
  }
}

variable "entra_tenant_id" {
  type        = string
  default     = ""
  description = "Optional Microsoft Entra ID Tenant ID for FEDERATED_PRINCIPAL OIDC token exchange tests."
}

variable "entra_audience_uri" {
  type        = string
  default     = "api://gcp-migration-bridges-ci"
  description = "Audience URI configured on the Entra ID resource app registration."
}

variable "monthly_budget_cap_usd" {
  type        = number
  default     = 25
  description = "Hard monthly USD ceiling before the automated kill-switch disables CI WIF and detaches billing."
}

provider "google" {
  project = var.project_id
  region  = var.region
}

provider "google-beta" {
  project = var.project_id
  region  = var.region
}

data "google_project" "ci" {
  project_id = var.project_id
}

# ------------------------------------------------------------------------------
# 1. Enable All Required GCP Backing, Identity, Audit & FinOps APIs
# ------------------------------------------------------------------------------
locals {
  required_apis = toset([
    "firestore.googleapis.com",
    "spanner.googleapis.com",
    "bigtable.googleapis.com",
    "bigtableadmin.googleapis.com",
    "pubsub.googleapis.com",
    "eventarc.googleapis.com",
    "eventarcpublishing.googleapis.com",
    "storage.googleapis.com",
    "secretmanager.googleapis.com",
    "parametermanager.googleapis.com",
    "cloudkms.googleapis.com",
    "cloudtasks.googleapis.com",
    "run.googleapis.com",
    "artifactregistry.googleapis.com",
    "iam.googleapis.com",
    "iamcredentials.googleapis.com",
    "sts.googleapis.com",
    "logging.googleapis.com",
    "monitoring.googleapis.com",
    "cloudtrace.googleapis.com",
    "cloudscheduler.googleapis.com",
    "serviceusage.googleapis.com",
    "billingbudgets.googleapis.com",
    "cloudbilling.googleapis.com",
    "aiplatform.googleapis.com",
    "modelarmor.googleapis.com",
    "workflows.googleapis.com",
    "workflowexecutions.googleapis.com",
    "identitytoolkit.googleapis.com",
  ])
}

resource "google_project_service" "apis" {
  for_each           = local.required_apis
  project            = var.project_id
  service            = each.value
  disable_on_destroy = false
}

# ------------------------------------------------------------------------------
# 2. Keyless GitHub Actions Workload Identity Federation (CI Runner Identity)
# ------------------------------------------------------------------------------
resource "google_iam_workload_identity_pool" "github_ci" {
  workload_identity_pool_id = "github-actions-ci-pool"
  display_name              = "GitHub Actions CI Pool"
  description               = "OIDC Federation for cloud-migration-bridges CI (can be disabled by $25 budget kill-switch)"
  depends_on                = [google_project_service.apis]
}

resource "google_iam_workload_identity_pool_provider" "github_oidc" {
  workload_identity_pool_id          = google_iam_workload_identity_pool.github_ci.workload_identity_pool_id
  workload_identity_pool_provider_id = "github-oidc"
  display_name                       = "GitHub Actions OIDC"

  attribute_mapping = {
    "google.subject"                = "assertion.sub"
    "attribute.actor"               = "assertion.actor"
    "attribute.repository"          = "assertion.repository"
    "attribute.repository_owner_id" = "assertion.repository_owner_id"
    "attribute.job_workflow_ref"    = "assertion.job_workflow_ref"
    "attribute.environment"         = "assertion.environment"
    "attribute.ref"                 = "assertion.ref"
  }

  # Strict repository, owner ID, environment, and workflow-ref lock.
  attribute_condition = "assertion.repository == '${var.github_repo}' && assertion.repository_owner_id == '${var.github_repo_owner_id}' && assertion.environment == 'gcp-live-train' && (assertion.job_workflow_ref == '${var.github_repo}/.github/workflows/weekly-layer3-train.yml@refs/heads/main' || assertion.job_workflow_ref == '${var.github_repo}/.github/workflows/weekly-layer3-train.yml@refs/heads/staging')"

  oidc {
    issuer_uri = "https://token.actions.githubusercontent.com"
  }
}

resource "google_service_account" "ci_train_runner" {
  account_id   = "ci-train-runner"
  display_name = "Layer 3 Weekly Test Train Runner"
  depends_on   = [google_project_service.apis]
}

resource "google_service_account_iam_member" "github_wif_binding" {
  service_account_id = google_service_account.ci_train_runner.name
  role               = "roles/iam.workloadIdentityUser"
  member             = "principalSet://iam.googleapis.com/${google_iam_workload_identity_pool.github_ci.name}/attribute.repository/${var.github_repo}"
}

locals {
  train_runner_roles = toset([
    "roles/datastore.owner",
    "roles/spanner.admin",
    "roles/bigtable.admin",
    "roles/pubsub.admin",
    "roles/eventarc.admin",
    "roles/eventarc.publisher",
    "roles/storage.admin",
    "roles/secretmanager.admin",
    "roles/parametermanager.admin",
    "roles/cloudkms.cryptoKeyEncrypterDecrypter",
    "roles/cloudtasks.admin",
    "roles/run.admin",
    "roles/artifactregistry.writer",
    "roles/iam.serviceAccountAdmin",
    "roles/iam.serviceAccountUser",
    "roles/logging.privateLogViewer",
    "roles/serviceusage.serviceUsageConsumer",
    "roles/aiplatform.user",
    "roles/modelarmor.admin",
    "roles/workflows.admin",
    "roles/workflows.invoker",
    "roles/identityplatform.admin",
  ])
}

resource "google_project_iam_member" "train_runner_perms" {
  for_each = local.train_runner_roles
  project  = var.project_id
  role     = each.value
  member   = "serviceAccount:${google_service_account.ci_train_runner.email}"
}

resource "google_project_service_identity" "eventarc_sa" {
  provider   = google-beta
  project    = var.project_id
  service    = "eventarc.googleapis.com"
  depends_on = [google_project_service.apis]
}

resource "google_project_iam_member" "eventarc_service_agent" {
  project = var.project_id
  role    = "roles/eventarc.serviceAgent"
  member  = google_project_service_identity.eventarc_sa.member
}

# ------------------------------------------------------------------------------
# 3. Bridge Federated Test Pool (Validates FEDERATED_PRINCIPAL User Audit Logs)
# ------------------------------------------------------------------------------
resource "google_iam_workload_identity_pool" "bridge_test_principals" {
  workload_identity_pool_id = "bridge-federated-test-pool"
  display_name              = "Bridge Federated Test Pool"
  depends_on                = [google_project_service.apis]
}

resource "google_iam_workload_identity_pool_provider" "entra_test_oidc" {
  count                              = var.entra_tenant_id != "" ? 1 : 0
  workload_identity_pool_id          = google_iam_workload_identity_pool.bridge_test_principals.workload_identity_pool_id
  workload_identity_pool_provider_id = "entra-id-oidc"
  display_name                       = "Microsoft Entra ID Test"

  attribute_mapping = {
    "google.subject" = "assertion.sub"
    "attribute.oid"  = "assertion.oid"
    "attribute.tid"  = "assertion.tid"
  }

  attribute_condition = "assertion.tid == '${var.entra_tenant_id}'"

  oidc {
    issuer_uri        = "https://login.microsoftonline.com/${var.entra_tenant_id}/v2.0"
    allowed_audiences = distinct([var.entra_audience_uri, "api://${var.entra_tenant_id}/gcp-migration-bridges-ci"])
  }
}

# ------------------------------------------------------------------------------
# 4. Persistent Shared Base Artifacts (KMS KeyRing, Artifact Registry, TF State)
# ------------------------------------------------------------------------------
resource "google_storage_bucket" "tfstate" {
  name                        = "${var.project_id}-tfstate"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  versioning {
    enabled = true
  }
  depends_on = [google_project_service.apis]
}

resource "google_artifact_registry_repository" "ci_images" {
  location      = var.region
  repository_id = "bridge-ci-images"
  format        = "DOCKER"
  description   = "Ephemeral Stage 1 Go bridge and Layer 3 cohort images (3-day auto-purge)"

  cleanup_policies {
    id     = "delete-older-than-3d"
    action = "DELETE"
    condition {
      older_than = "259200s" # 3 days
    }
  }
  depends_on = [google_project_service.apis]
}

resource "google_kms_key_ring" "ci_persistent" {
  name       = "bridge-ci-persistent-ring"
  location   = var.region
  depends_on = [google_project_service.apis]
}

resource "google_kms_crypto_key" "sts_session_aead" {
  name            = "bridge-sts-session-aead"
  key_ring        = google_kms_key_ring.ci_persistent.id
  purpose         = "ENCRYPT_DECRYPT"
  rotation_period = "2592000s" # 30 days
  version_template {
    algorithm        = "GOOGLE_SYMMETRIC_ENCRYPTION"
    protection_level = "SOFTWARE"
  }
}

resource "google_kms_crypto_key" "cohort_test_key" {
  name     = "bridge-cohort-test-key"
  key_ring = google_kms_key_ring.ci_persistent.id
  purpose  = "ENCRYPT_DECRYPT"
  version_template {
    algorithm        = "GOOGLE_SYMMETRIC_ENCRYPTION"
    protection_level = "SOFTWARE"
  }
}

# ------------------------------------------------------------------------------
# 5. Cloud Audit Logs Config (Enables Layer 3 Audit Assertions + 1-Day Retention)
# ------------------------------------------------------------------------------
locals {
  audited_services = toset([
    "storage.googleapis.com",
    "secretmanager.googleapis.com",
    "parametermanager.googleapis.com",
    "cloudkms.googleapis.com",
    "spanner.googleapis.com",
    "sts.googleapis.com",
    "firestore.googleapis.com",
    "pubsub.googleapis.com",
    "aiplatform.googleapis.com",
  ])
}

resource "google_project_iam_audit_config" "ci_data_access" {
  for_each = local.audited_services
  project  = var.project_id
  service  = each.value

  audit_log_config {
    log_type = "ADMIN_READ"
  }
  audit_log_config {
    log_type = "DATA_READ"
  }
  audit_log_config {
    log_type = "DATA_WRITE"
  }
}

resource "google_logging_project_bucket_config" "default_short_retention" {
  project        = var.project_id
  location       = "global"
  retention_days = 1
  bucket_id      = "_Default"
  depends_on     = [google_project_service.apis]
}

# ------------------------------------------------------------------------------
# 6. FinOps Billing Budget ($25/mo Default) -> Pub/Sub Push -> Kill-Switch Run
# ------------------------------------------------------------------------------
resource "google_pubsub_topic" "budget_alerts" {
  name       = "ci-budget-killswitch-alerts"
  depends_on = [google_project_service.apis]
}

resource "google_billing_budget" "ci_hard_cap" {
  billing_account = var.billing_account_id
  display_name    = "${var.project_id}-monthly-hard-cap"

  budget_filter {
    projects = ["projects/${data.google_project.ci.number}"]
  }

  amount {
    specified_amount {
      currency_code = "USD"
      units         = tostring(var.monthly_budget_cap_usd)
    }
  }

  threshold_rules {
    threshold_percent = 0.5
  }
  threshold_rules {
    threshold_percent = 1.0
  }

  all_updates_rule {
    pubsub_topic                   = google_pubsub_topic.budget_alerts.id
    schema_version                 = "1.0"
    disable_default_iam_recipients = false
  }
  depends_on = [google_project_service.apis]
}

resource "google_pubsub_topic_iam_member" "billing_budget_publisher" {
  project = var.project_id
  topic   = google_pubsub_topic.budget_alerts.name
  role    = "roles/pubsub.publisher"
  member  = "serviceAccount:billing-budget-alert@system.gserviceaccount.com"
}

resource "google_service_account" "killswitch_sa" {
  account_id   = "ci-budget-killswitch"
  display_name = "CI Budget Kill-Switch Enforcer"
  depends_on   = [google_project_service.apis]
}

resource "google_project_iam_member" "killswitch_wif_admin" {
  project = var.project_id
  role    = "roles/iam.workloadIdentityPoolAdmin"
  member  = "serviceAccount:${google_service_account.killswitch_sa.email}"
}

resource "google_project_iam_member" "killswitch_billing" {
  project = var.project_id
  role    = "roles/billing.projectManager"
  member  = "serviceAccount:${google_service_account.killswitch_sa.email}"
}

resource "google_cloud_run_v2_service" "budget_killswitch" {
  name                = "ci-budget-killswitch"
  location            = var.region
  ingress             = "INGRESS_TRAFFIC_ALL"
  deletion_protection = false

  template {
    service_account = google_service_account.killswitch_sa.email
    scaling {
      min_instance_count = 0
      max_instance_count = 1
    }
    containers {
      image   = "mirror.gcr.io/library/python:3.12-slim"
      command = ["python3", "-c"]
      args    = [file("${path.module}/killswitch/main.py")]
      env {
        name  = "GCP_PROJECT_ID"
        value = var.project_id
      }
      env {
        name  = "WIF_POOL_ID"
        value = google_iam_workload_identity_pool.github_ci.workload_identity_pool_id
      }
      env {
        name  = "WIF_PROVIDER_ID"
        value = google_iam_workload_identity_pool_provider.github_oidc.workload_identity_pool_provider_id
      }
    }
  }
  depends_on = [google_project_service.apis]
}

resource "google_cloud_run_v2_service_iam_member" "killswitch_pubsub_invoker" {
  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.budget_killswitch.name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.killswitch_sa.email}"
}

resource "google_pubsub_subscription" "budget_killswitch_push" {
  name  = "ci-budget-killswitch-push"
  topic = google_pubsub_topic.budget_alerts.id

  # Never expire due to inactivity (GCP default is 31 days).
  expiration_policy {
    ttl = ""
  }

  push_config {
    push_endpoint = google_cloud_run_v2_service.budget_killswitch.uri
    oidc_token {
      service_account_email = google_service_account.killswitch_sa.email
    }
  }
  depends_on = [google_cloud_run_v2_service_iam_member.killswitch_pubsub_invoker]
}

# ------------------------------------------------------------------------------
# 7. 30-Minute TTL Reaper Cloud Run Job + Cloud Scheduler (Orphan Cleanup)
# ------------------------------------------------------------------------------
resource "google_service_account" "reaper_sa" {
  account_id   = "ci-ttl-reaper"
  display_name = "CI Ephemeral Resource TTL Reaper"
  depends_on   = [google_project_service.apis]
}

resource "google_project_iam_member" "reaper_perms" {
  for_each = toset([
    "roles/spanner.admin",
    "roles/bigtable.admin",
    "roles/run.admin",
    "roles/pubsub.admin",
    "roles/storage.admin",
    "roles/datastore.owner",
    "roles/secretmanager.admin",
    "roles/cloudtasks.admin",
    "roles/eventarc.admin",
    "roles/workflows.admin",
  ])
  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.reaper_sa.email}"
}

resource "google_cloud_run_v2_job" "ttl_reaper" {
  name                = "ci-ttl-reaper"
  location            = var.region
  deletion_protection = false

  template {
    template {
      service_account = google_service_account.reaper_sa.email
      timeout         = "300s"
      max_retries     = 1
      containers {
        image   = "gcr.io/google.com/cloudsdktool/google-cloud-cli:slim"
        command = ["/bin/bash", "-c"]
        args    = [file("${path.module}/janitor/reap.sh")]
        env {
          name  = "GCP_PROJECT_ID"
          value = var.project_id
        }
        env {
          name  = "GCP_REGION"
          value = var.region
        }
      }
    }
  }
  depends_on = [google_project_service.apis]
}

resource "google_project_iam_member" "reaper_scheduler_invoker" {
  project = var.project_id
  role    = "roles/run.invoker"
  member  = "serviceAccount:${google_service_account.reaper_sa.email}"
}

resource "google_cloud_scheduler_job" "ttl_reaper_cron" {
  name        = "ci-ttl-reaper-every-30m"
  description = "Sweeps and deletes any ephemeral CI resources past labels.expires_epoch"
  schedule    = "*/30 * * * *"
  time_zone   = "Etc/UTC"
  region      = var.region

  http_target {
    http_method = "POST"
    uri         = "https://${var.region}-run.googleapis.com/apis/run.googleapis.com/v1/namespaces/${var.project_id}/jobs/${google_cloud_run_v2_job.ttl_reaper.name}:run"
    oauth_token {
      service_account_email = google_service_account.reaper_sa.email
    }
  }
  depends_on = [google_project_service.apis]
}

# ------------------------------------------------------------------------------
# Outputs Consumed Automatically by bootstrap-all.sh
# ------------------------------------------------------------------------------
output "gcp_ci_project_id" {
  value = var.project_id
}

output "gcp_wif_provider" {
  value = google_iam_workload_identity_pool_provider.github_oidc.name
}

output "gcp_ci_train_sa" {
  value = google_service_account.ci_train_runner.email
}

output "gcp_tfstate_bucket" {
  value = google_storage_bucket.tfstate.name
}

output "gcp_sts_kms_key_id" {
  value = google_kms_crypto_key.sts_session_aead.id
}

output "gcp_federated_test_pool" {
  value = google_iam_workload_identity_pool.bridge_test_principals.name
}

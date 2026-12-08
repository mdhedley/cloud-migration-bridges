# Azure Blob Storage Bridge (`terraform/modules/azure-blob-storage`)

Composable Terraform module wrapping [`../_shared`](../_shared/README.md) for the Azure Blob Storage migration bridge. Provisions Google Cloud Storage (GCS) buckets with `_bridge_staging/` lifecycle cleanup rules, optional Customer-Managed Encryption Keys (CMEK), resource-level least-privilege IAM bindings, and Stage 1 / Stage 2 bridge wiring on canonical HTTP port **`:8089`** using container image `ghcr.io/mdhedley/cloud-migration-bridges/azure-blob-storage:v0.5.1` (default `auth_mode = "FEDERATED_PRINCIPAL"`, `schema_mode = "BILINGUAL_NATIVE"`).

See [`../_shared/README.md`](../_shared/README.md), the [modules index](../README.md), [`docs/architecture/03-terraform-and-deployment-topologies.md`](../../../docs/architecture/03-terraform-and-deployment-topologies.md), [`docs/architecture/06-identity-and-audit-architecture.md`](../../../docs/architecture/06-identity-and-audit-architecture.md), and the [Azure Blob Storage bridge specification](../../../docs/specs/tier-1/09-azure-blob-storage.md).

## Requirements

| Name | Version |
|---|---|
| Terraform | `>= 1.9.0` |
| `hashicorp/google` | `>= 6.0.0, < 9.0.0` |

## Usage

```hcl
module "azure_blob_storage" {
  source = "github.com/mdhedley/cloud-migration-bridges//terraform/modules/azure-blob-storage?ref=v0.5.1"

  project_id             = "my-gcp-project"
  region                 = "us-central1"
  name_prefix            = "media"
  deployment_topology    = "sidecar_spec"
  auth_mode              = "FEDERATED_PRINCIPAL"
  audit_profile          = "mutations_and_denials"
  storage_account_name   = "mediastore1"
  workload_sa_email      = "app@my-gcp-project.iam.gserviceaccount.com"
  sts_session_kms_key_id = "projects/my-gcp-project/locations/us-central1/keyRings/ring/cryptoKeys/cmek"

  containers = [
    {
      name                 = "uploads"
      versioning_enabled   = true
      staging_cleanup_days = 3
    }
  ]
}
```

### Deployment Topologies

- **`sidecar_spec`** *(default)*: Emits `cloud_run_sidecar_container`, `k8s_native_sidecar_spec`, `app_container_depends_on`, and `k8s_termination_grace_period_seconds` bound to loopback `127.0.0.1:8089`.
- **`cloud_run_internal`**: Deploys an internal-only Cloud Run v2 service (`INGRESS_TRAFFIC_INTERNAL_ONLY`) with Direct VPC Egress (`vpc_network_id` is required, and `auth_mode = "WORKLOAD_PASSTHROUGH"` is strictly rejected).
- **`resources_only`**: Retires Stage 1 proxy compute for Stage 2/3 native migration, outputting `stage2_sdk_config` and native `app_env_vars` (`GCP_PROJECT_ID`, `GCP_REGION`, `BACKEND_PROFILE`, `SCHEMA_MODE`, `AUDIT_PROFILE`) without tearing down GCS buckets or audit sinks.

## Architecture & Resources Provisioned

- **Google Cloud Storage Buckets (`google_storage_bucket.container`)**: Provisions one bucket per entry in `var.containers` (`<project_id>-<name_prefix>-az-<name>` unless `bucket_name` is overridden) with `public_access_prevention = "enforced"`, `uniform_bucket_level_access` (default `true`), configurable `versioning` and `soft_delete_policy`, optional CMEK `encryption.default_kms_key_name` (per-container `kms_key_name` falling back to `var.sts_session_kms_key_id`), and an optional `Delete` lifecycle rule on `var.staging_prefix` (`_bridge_staging/`) after `staging_cleanup_days` when `var.enable_staging_lifecycle_rule = true`.
- **Resource-Level Least-Privilege IAM**: When `var.workload_sa_email` is set, grants `roles/storage.objectAdmin` (`google_storage_bucket_iam_member.workload_object_user`) and `roles/storage.legacyBucketReader` (`google_storage_bucket_iam_member.workload_bucket_reader`) per bucket (never project-level Storage roles), plus `roles/cloudkms.cryptoKeyEncrypterDecrypter` (`google_kms_crypto_key_iam_member.workload_cmek`) on each unique resolved KMS key.
- **Application & Bridge Environment Wiring**: Exposes `AZURE_STORAGE_BLOB_ENDPOINT` and `AZURE_STORAGE_CONNECTION_STRING` in `app_env_vars` (pointed at `http://127.0.0.1:8089` or `internal_service_uri`), and configures `GCS_PROJECT_ID`, `AZURE_STORAGE_ACCOUNT`, `AZURE_BLOB_STAGING_PREFIX`, and `ENABLE_PAGEBLOB_PROFILE` in `bridge_env_vars`.
- **Shared Base Composition (`module.shared`)**: Delegates Cloud Run sidecar / internal service generation, immutable Cloud Logging audit buckets/sinks (`audit_profile != "minimal"`), Data Access audit config, KMS STS session AEAD IAM, and `stage2_sdk_config` to [`../_shared`](../_shared/README.md).

## Inputs

| Name | Description | Type | Default | Required |
|---|---|---|---|---|
| `project_id` | Target GCP Project ID hosting GCS buckets, optional KMS bindings, audit sinks, IAM bindings, and optional internal Cloud Run service. | `string` | — | yes |
| `region` | Primary GCP region (for example, us-central1) for GCS buckets, Cloud Run services, and backing resources. | `string` | — | yes |
| `name_prefix` | Naming prefix applied to managed resources for multi-environment isolation. | `string` | `"bridge"` | no |
| `deployment_topology` | Bridge deployment topology: sidecar_spec, cloud_run_internal, or resources_only. | `string` | `"sidecar_spec"` | no |
| `auth_mode` | 3-mode cryptographic caller identity: FEDERATED_PRINCIPAL, VERIFIED_HMAC_MAPPING, or WORKLOAD_PASSTHROUGH. | `string` | `"FEDERATED_PRINCIPAL"` | no |
| `workforce_identity_pool_id` | Optional GCP Workforce Identity Pool ID for FEDERATED_PRINCIPAL principalSubject attribution. | `string` | `null` | no |
| `oidc_jwks_uri` | Optional upstream IdP HTTPS OIDC JWKS URI. | `string` | `null` | no |
| `oidc_issuer` | Optional expected HTTPS OIDC issuer (iss) URL. | `string` | `null` | no |
| `sts_session_kms_key_id` | Optional Cloud KMS CryptoKey resource ID used to seal stateless session keys and provide CMEK for GCS buckets. | `string` | `null` | no |
| `audit_profile` | Cloud Audit Logs & Layer 4 bridge.audit.v1 profile: mutations_and_denials, compliance_strict, or minimal. | `string` | `"mutations_and_denials"` | no |
| `immutable_audit_retention_days` | Retention period in days (1-3650) for the Cloud Logging audit bucket. | `number` | `365` | no |
| `backend_profile` | Backing GCP storage profile: gcs or cloud-storage. | `string` | `"gcs"` | no |
| `schema_mode` | Data representation mode: BILINGUAL_NATIVE or STRICT_ENVELOPE. | `string` | `"BILINGUAL_NATIVE"` | no |
| `auto_provision_dev` | Enables AUTO_PROVISION_DEV=true for non-production/emulator environments. | `bool` | `false` | no |
| `workload_sa_email` | Optional existing workload GCP Service Account email granted least-privilege resource-level IAM bindings. | `string` | `null` | no |
| `bridge_image_tag` | Pinned immutable OCI image tag or sha256 digest for the distroless azure-blob-storage container. | `string` | `"v0.5.1"` | no |
| `vpc_network_id` | VPC network resource ID required when deployment_topology is cloud_run_internal. | `string` | `null` | no |
| `labels` | User GCP resource labels applied to managed resources. | `map(string)` | `{}` | no |
| `containers` | Optional list of Azure Blob Storage containers to provision as GCS buckets with optional versioning, soft delete, CMEK, and _bridge_staging/ lifecycle cleanup. | `list(object({ name = string, bucket_name = optional(string), location = optional(string), storage_class = optional(string, "STANDARD"), versioning_enabled = optional(bool, false), soft_delete_retention_days = optional(number, 7), staging_cleanup_days = optional(number, 7), kms_key_name = optional(string), uniform_bucket_level_access = optional(bool, true) }))` | `[]` | no |
| `storage_account_name` | Logical Azure Storage account name surfaced in Stage 1 connection strings and Stage 2 config. | `string` | `"bridgeaccount"` | no |
| `staging_prefix` | GCS prefix used for uncommitted PutBlock staging fragments (cleaned automatically via bucket lifecycle rule). | `string` | `"_bridge_staging/"` | no |
| `enable_staging_lifecycle_rule` | When true, attaches a GCS lifecycle Delete rule on staging_prefix to garbage-collect uncommitted PutBlock blocks. | `bool` | `true` | no |
| `bridge_image_registry` | OCI image registry prefix for the bridge container image. | `string` | `"ghcr.io/mdhedley/cloud-migration-bridges"` | no |
| `audit_log_raw_keys` | When true, logs raw object/blob keys in Layer 4 audit events (default false logs salted SHA-256 hashes). | `bool` | `false` | no |
| `audit_read_sample_rate` | Read sampling rate in [0.0, 1.0] for Layer 4 audit logs. | `number` | `0` | no |
| `enable_pageblob_profile` | When true, enables the Azure PageBlob profile (ENABLE_PAGEBLOB_PROFILE=true) instead of rejecting PutPage in strict semantic mode. | `bool` | `false` | no |

## Outputs

| Name | Description |
|---|---|
| `app_env_vars` | Application runtime environment variables (AZURE_STORAGE_BLOB_ENDPOINT, AZURE_STORAGE_CONNECTION_STRING, or Stage 2 native config). |
| `cloud_run_sidecar_container` | Cloud Run v2 multi-container sidecar definition exposing HTTP :8089. |
| `k8s_native_sidecar_spec` | Hardened GKE 1.29+ native sidecar initContainer specification exposing HTTP :8089. |
| `internal_service_uri` | Deterministic VPC-internal Cloud Run service URI when deployment_topology == cloud_run_internal. |
| `stage2_sdk_config` | Stage 2 SDK configuration object for zero-downtime migration. |
| `gcp_resource_ids` | Merged GCP resource IDs provisioned by this module and _shared. |
| `cloud_run_service_uri` | Live GCP-assigned Cloud Run v2 service URI populated after apply. |
| `audit_log_bucket_id` | Provisioned Cloud Logging audit bucket ID. |
| `effective_labels` | Merged FinOps and governance labels. |
| `bridge_env_vars` | Resolved bridge runtime environment map. |
| `app_container_depends_on` | Cloud Run v2 app container depends_on list referencing the bridge sidecar container name in sidecar_spec topology, else empty list. |
| `k8s_termination_grace_period_seconds` | Recommended Kubernetes Pod terminationGracePeriodSeconds for GKE 1.29+ native sidecar pods in sidecar_spec topology, else null. |

## Testing

Run the hermetic mock-provider `terraform test` suite against an isolated temporary copy so `.terraform/` and `.terraform.lock.hcl` do not pollute the repository working tree:

```bash
terraform fmt -check -recursive -diff terraform/
TMP_TF="$(mktemp -d)" && trap 'rm -rf "$TMP_TF"' EXIT
cp -R terraform/modules "$TMP_TF/modules"
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/azure-blob-storage" init -backend=false -input=false -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/azure-blob-storage" validate -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/azure-blob-storage" test -no-color
```

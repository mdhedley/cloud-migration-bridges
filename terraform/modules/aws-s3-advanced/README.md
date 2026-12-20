# AWS S3 Advanced Bridge Terraform Module (`terraform/modules/aws-s3-advanced`)

Provisions **Google Cloud Storage (GCS)** buckets with versioning, optional Object Lock retention policies, multipart upload staging lifecycle cleanup, optional Cloud KMS customer-managed encryption keys (CMEK), resource-level least-privilege IAM, and Stage 1/2/3 wiring for the `aws-s3-advanced` migration bridge (`ghcr.io/mdhedley/cloud-migration-bridges/aws-s3-advanced:v0.5.1`, fixed HTTP port `:8090`). Emits `AWS_ENDPOINT_URL_S3` and, when `enable_sts_broker = true` *(default)*, `AWS_ENDPOINT_URL_STS` in `app_env_vars`.

See [`../_shared/README.md`](../_shared/README.md) for base module invariants, [`../../../docs/specs/tier-1/10-aws-s3-advanced.md`](../../../docs/specs/tier-1/10-aws-s3-advanced.md) for the service specification, [`../../../docs/architecture/03-terraform-and-deployment-topologies.md`](../../../docs/architecture/03-terraform-and-deployment-topologies.md) and [`../../../docs/architecture/06-identity-and-audit-architecture.md`](../../../docs/architecture/06-identity-and-audit-architecture.md) for deployment and security architecture, or return to the [modules index](../README.md).

## Requirements

| Name | Version |
|---|---|
| `terraform` | `>= 1.9.0` |
| `google` (`hashicorp/google`) | `>= 6.0.0, < 9.0.0` |

## Usage

```hcl
module "s3_bridge" {
  source = "github.com/mdhedley/cloud-migration-bridges//terraform/modules/aws-s3-advanced?ref=v0.5.1"

  project_id          = "my-gcp-project"
  region              = "us-central1"
  name_prefix         = "archive"
  deployment_topology = "sidecar_spec"
  auth_mode           = "FEDERATED_PRINCIPAL"
  workload_sa_email   = "app-workload@my-gcp-project.iam.gserviceaccount.com"

  buckets = [
    {
      name                            = "app-artifacts"
      versioning_enabled              = true
      abort_incomplete_multipart_days = 7
    }
  ]
}
```

> **Note:** Only `project_id` and `region` are required. For local monorepo composition, set `source = "./terraform/modules/aws-s3-advanced"`. Unlike the other AWS bridge modules, `aws-s3-advanced` always uses canonical port `8090` (it does not expose `listen_port`) and exposes `bridge_image_registry` to override the OCI registry prefix (`ghcr.io/mdhedley/cloud-migration-bridges` by default). Three `deployment_topology` modes are supported via `../_shared`: `sidecar_spec` *(default, binds `127.0.0.1:8090`)*, `cloud_run_internal` *(provisions an internal VPC Cloud Run service; requires `vpc_network_id` and forbids `auth_mode = "WORKLOAD_PASSTHROUGH"`)*, and `resources_only` *(Stage 2/3 sidecar retirement)*.

## Architecture & Resources Provisioned

- **Google Cloud Storage Buckets (`google_storage_bucket.s3_bucket`)**:
  - Provisions each bucket in `var.buckets` with `public_access_prevention = "enforced"` and `uniform_bucket_level_access = var.ubla_enabled` *(default `true`, matching `S3_UBLA_ENABLED`)*.
  - Enables object versioning and **per-object** GCS Object Retention (`enable_object_retention = true`) whenever `object_lock_enabled = true` so `_bridge_staging/` multipart upload cleanup is never blocked by a bucket-wide lock.
  - Restricts irreversible bucket-level `retention_policy` (`is_locked = true`) strictly to explicit opt-in `lock_bucket_retention_policy = true` with `default_retention_mode = "COMPLIANCE"`, `default_retention_days >= 1`, and `enable_staging_lifecycle_rule = false`.
  - **Operational caveat (ephemeral dev/CI projects):** Setting even `Unlocked` per-object retention on GCS causes `storage.googleapis.com` to attach a `resourcemanager.projects.delete` project lien that persists until explicitly removed (`gcloud alpha resource-manager liens delete <lien-name>`) after deleting all retained objects and buckets.
  - Configures CMEK via `kms_key_name` (falling back to `var.sts_session_kms_key_id` when unset) and attaches a GCS `Delete` lifecycle rule on `var.staging_prefix` (`_bridge_staging/` by default) after `abort_incomplete_multipart_days` when `enable_staging_lifecycle_rule = true`.
- **Resource-Level Least-Privilege IAM (when `workload_sa_email` is set)**:
  - `google_storage_bucket_iam_member.workload_object_user`: Grants `roles/storage.objectAdmin` per provisioned bucket (never project-level Storage IAM roles).
  - `google_storage_bucket_iam_member.workload_bucket_reader`: Grants `roles/storage.bucketViewer` per provisioned bucket.
  - `google_kms_crypto_key_iam_member.workload_cmek`: Grants `roles/cloudkms.cryptoKeyEncrypterDecrypter` per unique bucket CMEK key.
- **Shared Foundation (`module.shared` -> `../_shared`)**: Emits `cloud_run_sidecar_container` (`:8090`), `k8s_native_sidecar_spec` (`:8090`), `app_env_vars`, `stage2_sdk_config`, and lifecycle helpers; passes `GCS_PROJECT_ID`, `ENABLE_STS_BROKER`, `S3_MPU_STAGING_PREFIX`, and `S3_UBLA_ENABLED`; and conditionally provisions the internal Cloud Run service (`cloud_run_internal`), Layer 4 audit sinks, Data Access audit configs, and STS Cloud KMS IAM.

## Inputs

| Name | Description | Type | Default | Required |
|---|---|---|---|---|
| `project_id` | Target GCP Project ID hosting GCS buckets, optional Object Lock retention policies, KMS bindings, audit sinks, IAM bindings, and optional internal Cloud Run service. | `string` | `n/a` | yes |
| `region` | Primary GCP region (for example, us-central1) for GCS buckets, Cloud Run services, and backing resources. | `string` | `n/a` | yes |
| `name_prefix` | Naming prefix applied to managed resources for multi-environment isolation. | `string` | `"bridge"` | no |
| `deployment_topology` | Bridge deployment topology: sidecar_spec, cloud_run_internal, or resources_only. | `string` | `"sidecar_spec"` | no |
| `auth_mode` | 3-mode cryptographic caller identity: FEDERATED_PRINCIPAL, VERIFIED_HMAC_MAPPING, or WORKLOAD_PASSTHROUGH. | `string` | `"FEDERATED_PRINCIPAL"` | no |
| `workforce_identity_pool_id` | Optional GCP Workforce Identity Pool ID for FEDERATED_PRINCIPAL principalSubject attribution. | `string` | `null` | no |
| `oidc_jwks_uri` | Optional upstream IdP HTTPS OIDC JWKS URI. | `string` | `null` | no |
| `oidc_issuer` | Optional expected HTTPS OIDC issuer (iss) URL. | `string` | `null` | no |
| `sts_session_kms_key_id` | Optional Cloud KMS CryptoKey resource ID used to seal stateless STS session keys and provide CMEK for GCS buckets. | `string` | `null` | no |
| `audit_profile` | Cloud Audit Logs & Layer 4 bridge.audit.v1 profile: mutations_and_denials, compliance_strict, or minimal. | `string` | `"mutations_and_denials"` | no |
| `immutable_audit_retention_days` | Retention period in days (1-3650) for the Cloud Logging audit bucket. | `number` | `365` | no |
| `backend_profile` | Backing GCP storage profile: gcs or cloud-storage. | `string` | `"gcs"` | no |
| `schema_mode` | Data representation mode: BILINGUAL_NATIVE or STRICT_ENVELOPE. | `string` | `"BILINGUAL_NATIVE"` | no |
| `auto_provision_dev` | Enables AUTO_PROVISION_DEV=true for non-production/emulator environments. | `bool` | `false` | no |
| `workload_sa_email` | Optional existing workload GCP Service Account email granted least-privilege resource-level IAM bindings. | `string` | `null` | no |
| `bridge_image_tag` | Pinned immutable OCI image tag or sha256 digest for the distroless aws-s3-advanced container. | `string` | `"v0.5.1"` | no |
| `vpc_network_id` | VPC network resource ID required when deployment_topology is cloud_run_internal. | `string` | `null` | no |
| `labels` | User GCP resource labels applied to managed resources. | `map(string)` | `{}` | no |
| `buckets` | Optional list of S3 buckets to provision in GCS with versioning, optional Object Lock retention, CMEK, and MPU staging cleanup. | `list(object({ name = string, bucket_name = optional(string), location = optional(string), storage_class = optional(string, "STANDARD"), versioning_enabled = optional(bool, false), object_lock_enabled = optional(bool, false), default_retention_days = optional(number), default_retention_mode = optional(string, "GOVERNANCE"), abort_incomplete_multipart_days = optional(number, 7), kms_key_name = optional(string) }))` | `[]` | no |
| `enable_sts_broker` | Enables the embedded AWS STS AssumeRole/AssumeRoleWithWebIdentity endpoint on aws-s3-advanced. | `bool` | `true` | no |
| `staging_prefix` | GCS prefix used for uncommitted S3 multipart upload staging parts (cleaned via bucket lifecycle rule). | `string` | `"_bridge_staging/"` | no |
| `enable_staging_lifecycle_rule` | When true, attaches a GCS lifecycle Delete rule on staging_prefix to abort/clean stale MPU parts. | `bool` | `true` | no |
| `bridge_image_registry` | OCI image registry prefix for the bridge container image. | `string` | `"ghcr.io/mdhedley/cloud-migration-bridges"` | no |
| `audit_log_raw_keys` | When true, logs raw S3 object keys in Layer 4 audit events (default false logs salted SHA-256 hashes). | `bool` | `false` | no |
| `audit_read_sample_rate` | Read sampling rate in [0.0, 1.0] for Layer 4 audit logs. | `number` | `0` | no |
| `ubla_enabled` | When true (default), enforces GCS Uniform Bucket-Level Access (S3_UBLA_ENABLED=true) and strict non-uniform ACL rejection. | `bool` | `true` | no |

## Outputs

| Name | Description |
|---|---|
| `app_env_vars` | Application runtime environment variables (AWS_ENDPOINT_URL_S3, AWS_ENDPOINT_URL_STS, or Stage 2 native config). |
| `cloud_run_sidecar_container` | Cloud Run v2 multi-container sidecar definition exposing HTTP :8090. |
| `k8s_native_sidecar_spec` | Hardened GKE 1.29+ native sidecar initContainer specification exposing HTTP :8090. |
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

The module test suite (`tests/module.tftest.hcl`) uses Terraform's mock provider and runs with `$0` GCP spend and zero cloud credentials:

```bash
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir=terraform/modules/aws-s3-advanced init -backend=false -input=false -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir=terraform/modules/aws-s3-advanced validate -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir=terraform/modules/aws-s3-advanced test -no-color
```

If running directly inside a repository checkout, remove `terraform/modules/aws-s3-advanced/.terraform/` and `terraform/modules/aws-s3-advanced/.terraform.lock.hcl` afterward (or run `make test-unit`, which executes in an isolated temporary copy).

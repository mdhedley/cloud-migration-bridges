# `secrets-config-kms` Terraform Module

Composable Terraform module for the unified `secrets-config-kms` bridge (`ghcr.io/mdhedley/cloud-migration-bridges/secrets-config-kms:v0.5.1`, configurable via `bridge_image_registry` and `bridge_image_tag`). It provisions Google Cloud Secret Manager secrets, Cloud KMS key rings and crypto keys, resource-level least-privilege IAM bindings, and Stage 1 / Stage 2 application wiring.

- **Source APIs Emulated:** AWS Secrets Manager (`AWS_ENDPOINT_URL_SECRETS_MANAGER`), AWS SSM Parameter Store (`AWS_ENDPOINT_URL_SSM`), AWS KMS (`AWS_ENDPOINT_URL_KMS`), optional embedded AWS STS (`AWS_ENDPOINT_URL_STS` when `enable_sts_broker = true`), Azure Key Vault (`AZURE_KEYVAULT_URL`), and Azure App Configuration (`AZURE_APPCONFIG_ENDPOINT`).
- **GCP Target Services:** Cloud Secret Manager (`secretmanager.googleapis.com`) and Cloud KMS (`cloudkms.googleapis.com`).
- **Default Port:** HTTP `:8091` (canonical port from `../_shared`).

## Requirements

| Name | Version |
|---|---|
| terraform | `>= 1.9.0` |
| google (`hashicorp/google`) | `>= 6.0.0, < 9.0.0` |

## Deployment Topologies & Safety Defaults

This module composes [`../_shared`](../_shared/README.md) and supports three `deployment_topology` modes:

- `sidecar_spec` *(default)*: Emits `cloud_run_sidecar_container` and `k8s_native_sidecar_spec` bound strictly to `127.0.0.1:8091`, and populates `AWS_ENDPOINT_URL_SECRETS_MANAGER`, `AWS_ENDPOINT_URL_SSM`, `AWS_ENDPOINT_URL_KMS`, `AWS_ENDPOINT_URL_STS` (when `enable_sts_broker = true`), `AZURE_KEYVAULT_URL`, and `AZURE_APPCONFIG_ENDPOINT` in `app_env_vars`.
- `cloud_run_internal`: Provisions a VPC-internal Cloud Run v2 service (`INGRESS_TRAFFIC_INTERNAL_ONLY`) with Direct VPC Egress (`vpc_network_id` is required). Combining `cloud_run_internal` with `auth_mode = "WORKLOAD_PASSTHROUGH"` is strictly rejected at `plan` time.
- `resources_only`: Retires Stage 1 proxy compute for Stage 2/3 migration, emitting `stage2_sdk_config` and `GCP_PROJECT_ID`/`GCP_REGION` in `app_env_vars` while preserving Secret Manager secrets, KMS keys, audit sinks, and IAM bindings.

> **Cloud Run Multi-Container Note:** In Cloud Run v2 multi-container services, only the ingress application container declares a `ports {}` block; the bridge sidecar omits `ports {}` and the application container declares `depends_on = module.secrets_bridge.app_container_depends_on` (referencing `cloud_run_sidecar_container.name`).

### Module-Specific Invariants

- **Resource-Level Least-Privilege IAM:** Secret access is bound strictly per-secret via `google_secret_manager_secret_iam_member` (`roles/secretmanager.secretAccessor` and `roles/secretmanager.secretVersionManager`), and KMS access is bound strictly per-key via `google_kms_crypto_key_iam_member` (`roles/cloudkms.signerVerifier` for `ASYMMETRIC_SIGN`, else `roles/cloudkms.cryptoKeyEncrypterDecrypter`). Project-level Secret Manager or KMS admin roles are never granted.
- **Hierarchical Path Normalization:** `/` delimiters in `secrets` and `ssm_parameters` names are mapped to `_--_` (SSM parameters are prefixed with `ssm_--_` and labeled `ssm-parameter = "true"`).
- **CMEK & Key Rotation Defaults:** Secrets default CMEK to `kms_key_name` or fall back to `sts_session_kms_key_id` when set. Symmetric `ENCRYPT_DECRYPT` keys apply `rotation_period` (default `7776000s`), whereas asymmetric or MAC keys automatically set `rotation_period = null`.
- **Caller-Partitioned Cache & Audit Redaction:** `cache_ttl_seconds` (`0..3600`, default `60`) configures the HMAC-partitioned caller-principal cache, and `audit_log_raw_keys = false` (default) emits salted SHA-256 hashes instead of raw secret/key names.

## Usage

When referencing this module from a local checkout, replace the Git `source` below with a relative path such as `./terraform/modules/secrets-config-kms`.

### 1. Loopback Sidecar with Secrets, SSM Parameters, and KMS Keys (`sidecar_spec`)

```hcl
module "secrets_bridge" {
  source = "github.com/mdhedley/cloud-migration-bridges//terraform/modules/secrets-config-kms?ref=v0.5.1"

  project_id          = "my-gcp-project"
  region              = "us-central1"
  name_prefix         = "sec"
  deployment_topology = "sidecar_spec"
  auth_mode           = "FEDERATED_PRINCIPAL"
  workload_sa_email   = "app@my-gcp-project.iam.gserviceaccount.com"
  cache_ttl_seconds   = 60

  secrets = [
    {
      name                  = "prod/db/password"
      replication_locations = ["us-central1", "us-east1"]
    }
  ]

  ssm_parameters = [
    {
      name = "/app/db/host"
    }
  ]

  kms_keys = [
    {
      name    = "app-master-key"
      purpose = "ENCRYPT_DECRYPT"
    },
    {
      name      = "jwt-signing-key"
      purpose   = "ASYMMETRIC_SIGN"
      algorithm = "EC_SIGN_P256_SHA256"
    }
  ]
}
```

### 2. VPC-Internal Cloud Run Gateway (`cloud_run_internal`)

```hcl
module "secrets_bridge_internal" {
  source = "github.com/mdhedley/cloud-migration-bridges//terraform/modules/secrets-config-kms?ref=v0.5.1"

  project_id          = "my-gcp-project"
  region              = "us-central1"
  name_prefix         = "kms"
  deployment_topology = "cloud_run_internal"
  auth_mode           = "VERIFIED_HMAC_MAPPING"
  vpc_network_id      = "projects/my-gcp-project/global/networks/prod-vpc"
  workload_sa_email   = "app@my-gcp-project.iam.gserviceaccount.com"

  secrets = [
    {
      name = "api-token"
    }
  ]
}
```

## Architecture & Resources Provisioned

### Direct Resources (`main.tf`)

- `google_secret_manager_secret.managed_secret`: Provisions Secret Manager secrets for each entry in `var.secrets` and `var.ssm_parameters`, supporting automatic or user-managed regional replication and optional CMEK.
- `google_kms_key_ring.bridge_ring[0]` *(when `length(var.kms_keys) > 0`)*: Provisions a regional Cloud KMS KeyRing named `coalesce(var.kms_key_ring_name, "${var.name_prefix}-bridge-keyring")`.
- `google_kms_crypto_key.bridge_key`: Provisions Cloud KMS CryptoKeys with configured `purpose`, `algorithm`, `protection_level`, and conditional `rotation_period` (`ENCRYPT_DECRYPT` only).
- `google_secret_manager_secret_iam_member.workload_secret_accessor` & `workload_secret_version_manager` *(when `workload_sa_email != null`)*: Per-secret `roles/secretmanager.secretAccessor` and `roles/secretmanager.secretVersionManager` bindings.
- `google_kms_crypto_key_iam_member.workload_kms_crypto` *(when `workload_sa_email != null`)*: Per-key `roles/cloudkms.signerVerifier` (for `ASYMMETRIC_SIGN`) or `roles/cloudkms.cryptoKeyEncrypterDecrypter`.

### Shared Base Resources (`module.shared` / `../_shared`)

- `google_cloud_run_v2_service.internal[0]` *(only when `deployment_topology == "cloud_run_internal"`)*: VPC-internal Cloud Run v2 service with Direct VPC Egress and `/healthz/ready` + `/healthz/live` probes on `:8091`.
- `google_logging_project_bucket_config.bridge_audit[0]`, `google_logging_project_sink.bridge_audit[0]`, and `google_project_iam_member.audit_sink_writer[0]` *(when `audit_profile != "minimal"`)*: Layer 4 `bridge.audit.v1` audit bucket and sink.
- `google_project_iam_member.audit_log_writer[0]` *(when `audit_profile != "minimal"`)* and `google_kms_crypto_key_iam_member.sts_session_aead[0]` *(when `auth_mode == "FEDERATED_PRINCIPAL"` and `sts_session_kms_key_id != null`)*.

### Bridge Environment Configuration (`main.tf`)

Exports `GCP_PROJECT_ID`, `GCP_REGION`, `ENABLE_STS_BROKER`, and `SECRET_CACHE_TTL_SECONDS` into `bridge_env_vars`.

## Inputs

| Name | Description | Type | Default | Required |
|---|---|---|---|---|
| `project_id` | Target GCP Project ID hosting Secret Manager secrets, Cloud KMS key rings/crypto keys, audit sinks, IAM bindings, and optional internal Cloud Run service. | `string` | `n/a` | yes |
| `region` | Primary GCP region (for example, us-central1) for Cloud KMS key rings, Cloud Run services, and backing resources. | `string` | `n/a` | yes |
| `name_prefix` | Naming prefix applied to managed resources for multi-environment isolation. | `string` | `"bridge"` | no |
| `deployment_topology` | Bridge deployment topology: sidecar_spec, cloud_run_internal, or resources_only. | `string` | `"sidecar_spec"` | no |
| `auth_mode` | 3-mode cryptographic caller identity: FEDERATED_PRINCIPAL, VERIFIED_HMAC_MAPPING, or WORKLOAD_PASSTHROUGH. | `string` | `"FEDERATED_PRINCIPAL"` | no |
| `workforce_identity_pool_id` | Optional GCP Workforce Identity Pool ID for FEDERATED_PRINCIPAL principalSubject attribution. | `string` | `null` | no |
| `oidc_jwks_uri` | Optional upstream IdP HTTPS OIDC JWKS URI. | `string` | `null` | no |
| `oidc_issuer` | Optional expected HTTPS OIDC issuer (iss) URL. | `string` | `null` | no |
| `sts_session_kms_key_id` | Optional Cloud KMS CryptoKey resource ID used to seal stateless STS session keys and provide CMEK for Secret Manager secrets. | `string` | `null` | no |
| `audit_profile` | Cloud Audit Logs & Layer 4 bridge.audit.v1 profile: mutations_and_denials, compliance_strict, or minimal. | `string` | `"mutations_and_denials"` | no |
| `immutable_audit_retention_days` | Retention period in days (1-3650) for the Cloud Logging audit bucket. | `number` | `365` | no |
| `backend_profile` | Backing GCP secrets/config/KMS profile: secret-manager-kms, secret-manager, or cloud-kms. | `string` | `"secret-manager-kms"` | no |
| `schema_mode` | Data representation mode: BILINGUAL_NATIVE or STRICT_ENVELOPE. | `string` | `"BILINGUAL_NATIVE"` | no |
| `auto_provision_dev` | Enables AUTO_PROVISION_DEV=true for non-production/emulator environments. | `bool` | `false` | no |
| `workload_sa_email` | Optional existing workload GCP Service Account email granted least-privilege resource-level IAM bindings. | `string` | `null` | no |
| `bridge_image_tag` | Pinned immutable OCI image tag or sha256 digest for the distroless secrets-config-kms container. | `string` | `"v0.5.1"` | no |
| `vpc_network_id` | VPC network resource ID required when deployment_topology is cloud_run_internal. | `string` | `null` | no |
| `labels` | User GCP resource labels applied to managed resources. | `map(string)` | `{}` | no |
| `secrets` | Optional list of Secrets Manager / Key Vault secrets to provision in GCP Secret Manager. | `list(object({ name = string replication_locations = optional(list(string), []) kms_key_name = optional(string) labels = optional(map(string), {}) }))` | `[]` | no |
| `ssm_parameters` | Optional list of AWS SSM Parameter Store parameters backed in GCP Secret Manager. | `list(object({ name = string kms_key_name = optional(string) }))` | `[]` | no |
| `kms_key_ring_name` | Optional Cloud KMS KeyRing name provisioned when kms_keys is non-empty. | `string` | `null` | no |
| `kms_keys` | Optional list of Cloud KMS CryptoKeys provisioned for AWS KMS / Azure Key Vault Keys. | `list(object({ name = string purpose = optional(string, "ENCRYPT_DECRYPT") algorithm = optional(string, "GOOGLE_SYMMETRIC_ENCRYPTION") rotation_period = optional(string, "7776000s") protection_level = optional(string, "SOFTWARE") }))` | `[]` | no |
| `enable_sts_broker` | Enables the embedded AWS STS AssumeRole/AssumeRoleWithWebIdentity endpoint on secrets-config-kms. | `bool` | `true` | no |
| `cache_ttl_seconds` | TTL in seconds (0-3600) for the HMAC-partitioned caller-principal secret/config cache. | `number` | `60` | no |
| `bridge_image_registry` | OCI image registry prefix for the bridge container image. | `string` | `"ghcr.io/mdhedley/cloud-migration-bridges"` | no |
| `audit_log_raw_keys` | When true, logs raw secret/parameter/key names in Layer 4 audit events (default false logs salted SHA-256 hashes). | `bool` | `false` | no |
| `audit_read_sample_rate` | Read sampling rate in [0.0, 1.0] for Layer 4 audit logs. | `number` | `0` | no |

## Outputs

| Name | Description |
|---|---|
| `app_env_vars` | Application runtime environment variables for AWS Secrets Manager, SSM, KMS, STS, Azure Key Vault, and App Configuration. |
| `cloud_run_sidecar_container` | Cloud Run v2 multi-container sidecar definition exposing HTTP :8091. |
| `k8s_native_sidecar_spec` | Hardened GKE 1.29+ native sidecar initContainer specification exposing HTTP :8091. |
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

Run formatting, validation, and hermetic mock-provider `terraform test` checks from a temporary copy (or clean `.terraform/` afterwards) with zero GCP credentials required:

```bash
terraform fmt -check -recursive -diff terraform/
TMP_TF="$(mktemp -d)" && cp -R terraform/modules "$TMP_TF/modules"
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/secrets-config-kms" init -backend=false -input=false -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/secrets-config-kms" validate -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/secrets-config-kms" test -no-color
rm -rf "$TMP_TF"
```

## Related Documentation

- [Shared Base Module (`../_shared/README.md`)](../_shared/README.md)
- [Terraform Modules Index (`../README.md`)](../README.md)
- [Terraform and Deployment Topologies (`03-terraform-and-deployment-topologies.md`)](../../../docs/architecture/03-terraform-and-deployment-topologies.md)
- [Identity and Audit Architecture (`06-identity-and-audit-architecture.md`)](../../../docs/architecture/06-identity-and-audit-architecture.md)
- [Secrets, Config & KMS Bridge Specification](../../../docs/specs/tier-1/11-secrets-config-kms.md)

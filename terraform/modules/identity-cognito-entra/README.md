# `identity-cognito-entra` Terraform Module

Composable Terraform module for the unified `identity-cognito-entra` bridge (`ghcr.io/mdhedley/cloud-migration-bridges/identity-cognito-entra:v0.5.1`, configurable via `bridge_image_registry` and `bridge_image_tag`). It provisions Google Cloud Identity Platform configuration, multi-tenant pools, inbound OIDC and SAML identity provider configs, least-privilege IAM bindings, compliance-strict Data Access Audit Logs, and Stage 1 / Stage 2 application wiring.

- **Source APIs Emulated:** AWS Cognito Identity Provider (`AWS_ENDPOINT_URL_COGNITO_IDENTITY_PROVIDER`), optional embedded AWS STS (`AWS_ENDPOINT_URL_STS` when `enable_sts_broker = true`), and Microsoft Entra External ID / B2C OIDC discovery and OAuth2 token/userInfo endpoints (`ENTRA_AUTHORITY_ENDPOINT` when `enable_entra_oidc_adapter = true`).
- **GCP Target Services:** Google Cloud Identity Platform (`identitytoolkit.googleapis.com`), Cloud Run (`run.googleapis.com`), and optional Cloud Firestore (`firestore.googleapis.com`) for `>1,000B` custom claims overflow storage (`_bridge_idp_claims`).
- **Default Port:** HTTP `:8094` (overridable via `listen_port`).

## Requirements

| Name | Version |
|---|---|
| terraform | `>= 1.9.0` |
| google (`hashicorp/google`) | `>= 6.0.0, < 9.0.0` |

## Deployment Topologies & Safety Defaults

This module composes [`../_shared`](../_shared/README.md) and supports three `deployment_topology` modes:

- `sidecar_spec` *(default)*: Emits `cloud_run_sidecar_container` and `k8s_native_sidecar_spec` bound strictly to `127.0.0.1:8094`, and populates `AWS_ENDPOINT_URL_COGNITO_IDENTITY_PROVIDER`, `AWS_ENDPOINT_URL_STS` (when `enable_sts_broker = true`), and `ENTRA_AUTHORITY_ENDPOINT` (when `enable_entra_oidc_adapter = true`) in `app_env_vars`.
- `cloud_run_internal`: Provisions a VPC-internal Cloud Run v2 service (`INGRESS_TRAFFIC_INTERNAL_ONLY`) with Direct VPC Egress (`vpc_network_id` is required). Combining `cloud_run_internal` with `auth_mode = "WORKLOAD_PASSTHROUGH"` is strictly rejected at `plan` time.
- `resources_only`: Retires Stage 1 proxy compute for Stage 2/3 migration, emitting `stage2_sdk_config` and `GCP_PROJECT_ID`/`GCP_REGION` in `app_env_vars` while preserving Identity Platform resources and IAM bindings.

> **Cloud Run Multi-Container Note:** In Cloud Run v2 multi-container services, only the ingress application container declares a `ports {}` block; the bridge sidecar omits `ports {}` and the application container declares `depends_on = module.identity_bridge.app_container_depends_on` (referencing `cloud_run_sidecar_container.name`).

### Module-Specific Invariants

- **Compliance-Strict Audit Default:** `audit_profile` defaults to `"compliance_strict"` (unlike non-identity bridge modules that default to `"mutations_and_denials"`), locking the immutable Cloud Logging audit bucket and enabling `DATA_READ` Data Access Audit Logs.
- **Least-Privilege Identity IAM:** Grants `roles/identityplatform.viewer` by default; `roles/identityplatform.admin` is provisioned only when `enable_admin_mutations = true` or `auto_provision_dev = true` (never `roles/owner` or `roles/editor`).
- **Firestore Claims Overflow (`>1,000B`):** Setting `enable_claims_overflow_store = true` or `backend_profile = "identity-platform-firestore-claims-overflow"` configures Firestore overflow persistence (`claims_overflow_max_bytes` validated to `256..950` below Identity Platform's `1,000B` hard ceiling) and grants `roles/datastore.user` scoped by IAM condition to `projects/${var.project_id}/databases/${var.firestore_database_id}`.
- **Sensitive OIDC Client Secrets (`oidc_idp_client_secrets`):** Client secrets are supplied in a separate `sensitive = true` map (`oidc_idp_client_secrets`) keyed by `oidc_idp_configs` map key so Terraform masks them in plan/apply output. Never commit plaintext secrets in `.tf` files, and encrypt Terraform state at rest.

## Usage

When referencing this module from a local checkout, replace the Git `source` below with a relative path such as `./terraform/modules/identity-cognito-entra`.

### 1. Loopback Sidecar with Multi-Tenant Identity & Inbound OIDC (`sidecar_spec`)

```hcl
variable "entra_client_secret" {
  type      = string
  sensitive = true
  default   = null
}

module "identity_bridge" {
  source = "github.com/mdhedley/cloud-migration-bridges//terraform/modules/identity-cognito-entra?ref=v0.5.1"

  project_id                  = "my-gcp-project"
  region                      = "us-central1"
  name_prefix                 = "ciam"
  deployment_topology         = "sidecar_spec"
  auth_mode                   = "FEDERATED_PRINCIPAL"
  workload_sa_email           = "app@my-gcp-project.iam.gserviceaccount.com"
  blocking_before_sign_in_uri = "https://blocking-fn.a.run.app/beforeSignIn"

  tenants = {
    corp-users = {
      display_name          = "Corporate Users"
      allow_password_signup = true
    }
  }

  oidc_idp_configs = {
    entra = {
      client_id = "entra-client-id"
      issuer    = "https://login.microsoftonline.com/common/v2.0"
    }
  }

  oidc_idp_client_secrets = {
    entra = var.entra_client_secret
  }
}
```

### 2. VPC-Internal Cloud Run Gateway with Firestore Claims Overflow (`cloud_run_internal`)

```hcl
module "identity_bridge_internal" {
  source = "github.com/mdhedley/cloud-migration-bridges//terraform/modules/identity-cognito-entra?ref=v0.5.1"

  project_id            = "my-gcp-project"
  region                = "us-central1"
  name_prefix           = "ciam"
  deployment_topology   = "cloud_run_internal"
  auth_mode             = "FEDERATED_PRINCIPAL"
  backend_profile       = "identity-platform-firestore-claims-overflow"
  firestore_database_id = "(default)"
  vpc_network_id        = "projects/my-gcp-project/global/networks/prod-vpc"
  workload_sa_email     = "app@my-gcp-project.iam.gserviceaccount.com"
}
```

## Architecture & Resources Provisioned

### Direct Resources (`main.tf`)

- `google_identity_platform_config.default[0]` *(when `manage_identity_platform_config = true`)*: Configures `authorized_domains`, `multi_tenant { allow_tenants }`, email/password sign-in, and optional `blocking_functions` (`beforeSignIn` / `beforeCreate`).
- `google_identity_platform_tenant.tenant`: Provisions multi-tenant Identity Platform pools (`deletion_policy = "DELETE"` when `auto_provision_dev = true`, else `"ABANDON"`).
- `google_identity_platform_oauth_idp_config.oidc`: Provisions inbound OIDC IdP configs (auto-prefixing `oidc.` if omitted from the map key).
- `google_identity_platform_inbound_saml_config.saml`: Provisions inbound SAML IdP configs (auto-prefixing `saml.` if omitted from the map key).
- `google_project_iam_member.identity_viewer`: Always grants least-privilege `roles/identityplatform.viewer` to `workload_sa_email` and `workforce_principal_set` (when configured).
- `google_project_iam_member.identity_admin`: Grants `roles/identityplatform.admin` only when `enable_admin_mutations = true` or `auto_provision_dev = true`.
- `google_project_iam_member.firestore_claims_overflow`: Grants `roles/datastore.user` with a database-scoped IAM condition when `enable_claims_overflow_store = true` or `backend_profile == "identity-platform-firestore-claims-overflow"`.

### Shared Base Resources (`module.shared` / `../_shared`)

- `google_cloud_run_v2_service.internal[0]` *(only when `deployment_topology == "cloud_run_internal"`)*: VPC-internal Cloud Run v2 service with Direct VPC Egress and `/healthz/ready` + `/healthz/live` probes on `:8094`.
- `google_logging_project_bucket_config.bridge_audit[0]`, `google_logging_project_sink.bridge_audit[0]`, and `google_project_iam_member.audit_sink_writer[0]` *(locked bucket by default under `audit_profile = "compliance_strict"` when `enable_immutable_audit_sink = true`)*.
- `google_project_iam_audit_config.data_access` *(when `enable_data_access_audit_logs = true` and `audit_profile != "minimal"`)*: Enables Data Access Audit Logs for `identitytoolkit.googleapis.com`, `run.googleapis.com`, and (when claims overflow is active) `firestore.googleapis.com`.
- `google_project_iam_member.audit_log_writer[0]` and `google_kms_crypto_key_iam_member.sts_session_aead[0]` *(when `auth_mode == "FEDERATED_PRINCIPAL"` and `sts_session_kms_key_id != null`)*.

### Bridge Environment Configuration (`locals.tf`)

Exports `GCP_PROJECT_ID`, `GCP_REGION`, `ENABLE_STS_BROKER`, `ENABLE_ENTRA_OIDC_ADAPTER`, `CLAIMS_OVERFLOW_MAX_BYTES`, `CLAIMS_OVERFLOW_STORE` (`"firestore"` or `"memory"`), `CLAIMS_OVERFLOW_COLLECTION`, and `FIRESTORE_DATABASE_ID` into `bridge_env_vars`.

## Inputs

| Name | Description | Type | Default | Required |
|---|---|---|---|---|
| `project_id` | Target GCP Project ID hosting Identity Platform, optional Firestore claims-overflow storage, audit sinks, IAM bindings, and optional internal Cloud Run services. | `string` | `n/a` | yes |
| `region` | Primary GCP region (for example, us-central1) for Cloud Run services and optional backing resources. | `string` | `n/a` | yes |
| `name_prefix` | Naming prefix applied to managed resources for multi-environment isolation. | `string` | `"bridge"` | no |
| `deployment_topology` | Bridge deployment topology: sidecar_spec, cloud_run_internal, or resources_only. | `string` | `"sidecar_spec"` | no |
| `auth_mode` | 3-mode cryptographic caller identity: FEDERATED_PRINCIPAL, VERIFIED_HMAC_MAPPING, or WORKLOAD_PASSTHROUGH. | `string` | `"FEDERATED_PRINCIPAL"` | no |
| `workforce_identity_pool_id` | Optional GCP Workforce Identity Pool ID for FEDERATED_PRINCIPAL principalSubject attribution. | `string` | `null` | no |
| `oidc_jwks_uri` | Optional upstream IdP HTTPS OIDC JWKS URI. | `string` | `null` | no |
| `oidc_issuer` | Optional expected HTTPS OIDC issuer (iss) URL. | `string` | `null` | no |
| `sts_session_kms_key_id` | Optional Cloud KMS CryptoKey resource ID used to seal stateless AWS STS session tokens. | `string` | `null` | no |
| `audit_profile` | Cloud Audit Logs & Layer 4 bridge.audit.v1 profile: compliance_strict (default for identity), mutations_and_denials, or minimal. | `string` | `"compliance_strict"` | no |
| `immutable_audit_retention_days` | Retention period in days (1-3650) for the Cloud Logging audit bucket. | `number` | `365` | no |
| `backend_profile` | Backing GCP profile: identity-platform-multi-tenant or identity-platform-firestore-claims-overflow. | `string` | `"identity-platform-multi-tenant"` | no |
| `schema_mode` | Data representation mode: BILINGUAL_NATIVE or STRICT_ENVELOPE. | `string` | `"BILINGUAL_NATIVE"` | no |
| `auto_provision_dev` | Enables AUTO_PROVISION_DEV=true for non-production/emulator environments. | `bool` | `false` | no |
| `workload_sa_email` | Optional existing workload GCP Service Account email granted least-privilege Identity Platform (and conditional Firestore claims-overflow) IAM bindings. | `string` | `null` | no |
| `bridge_image_tag` | Pinned immutable OCI image tag or sha256 digest for the distroless identity-cognito-entra container. | `string` | `"v0.5.1"` | no |
| `vpc_network_id` | VPC network resource ID required when deployment_topology is cloud_run_internal. | `string` | `null` | no |
| `labels` | User GCP resource labels applied to managed resources. | `map(string)` | `{}` | no |
| `bridge_image_registry` | OCI image registry prefix for the bridge container image. | `string` | `"ghcr.io/mdhedley/cloud-migration-bridges"` | no |
| `listen_port` | Optional override for the bridge HTTP listen port (defaults to 8094 from _shared port map). | `number` | `null` | no |
| `enable_immutable_audit_sink` | When true and audit_profile != minimal, provisions the Cloud Logging audit bucket and sink. | `bool` | `true` | no |
| `allow_destructive_dev` | Enables ALLOW_DESTRUCTIVE_DEV=true for ephemeral dev teardown. | `bool` | `false` | no |
| `audit_log_raw_keys` | When true, logs raw identifiers in Layer 4 audit events. | `bool` | `false` | no |
| `audit_read_sample_rate` | Read sampling rate in [0.0, 1.0] for Layer 4 audit logs. | `number` | `0` | no |
| `oidc_audiences` | Optional list of accepted OIDC aud claim values. | `list(string)` | `[]` | no |
| `direct_path_enabled` | When true, sets GOOGLE_CLOUD_ENABLE_DIRECT_PATH_XDS=true. | `bool` | `false` | no |
| `enable_sts_broker` | Enables the built-in AWS STS AssumeRole/AssumeRoleWithWebIdentity endpoint on :8094. | `bool` | `true` | no |
| `enable_entra_oidc_adapter` | Enables the Microsoft Entra External ID / B2C OIDC discovery and OAuth2 token/userInfo adapter on :8094. | `bool` | `true` | no |
| `enable_claims_overflow_store` | When true (or when backend_profile == identity-platform-firestore-claims-overflow), configures Firestore _bridge_idp_claims overflow persistence and grants scoped roles/datastore.user. | `bool` | `false` | no |
| `firestore_database_id` | Firestore database ID used for >1,000B claims_overflow storage and group reverse-index. | `string` | `"(default)"` | no |
| `claims_overflow_collection` | Firestore collection name storing untruncated >1,000B custom claims payloads. | `string` | `"_bridge_idp_claims"` | no |
| `claims_overflow_max_bytes` | Compact UTF-8 JSON byte budget (<= 950 to stay safely below Identity Platform's 1,000-byte ceiling). | `number` | `950` | no |
| `enable_admin_mutations` | When true (or auto_provision_dev = true), grants roles/identityplatform.admin for Admin* user mutations; default false grants least-privilege roles/identityplatform.viewer. | `bool` | `false` | no |
| `manage_identity_platform_config` | When true, manages google_identity_platform_config project-level settings. | `bool` | `true` | no |
| `allow_tenants` | Enables multi-tenancy on google_identity_platform_config. | `bool` | `true` | no |
| `authorized_domains` | Authorized domains configured on google_identity_platform_config. | `list(string)` | `["localhost"]` | no |
| `blocking_before_sign_in_uri` | Optional HTTPS Cloud Run / Blocking Function URI invoked for Identity Platform beforeSignIn. | `string` | `null` | no |
| `blocking_before_create_uri` | Optional HTTPS Cloud Run / Blocking Function URI invoked for Identity Platform beforeCreate. | `string` | `null` | no |
| `tenants` | Map of Identity Platform tenants to provision (mapped from Cognito User Pools or Entra B2C tenants). | `map(object({ display_name = string allow_password_signup = optional(bool, true) enable_email_link_signin = optional(bool, false) disable_auth = optional(bool, false) }))` | `{}` | no |
| `oidc_idp_configs` | Map of inbound OIDC Identity Provider configurations for Identity Platform. | `map(object({ client_id = string issuer = string display_name = optional(string) enabled = optional(bool, true) response_type_id_token = optional(bool, true) response_type_code = optional(bool, false) }))` | `{}` | no |
| `oidc_idp_client_secrets` | Sensitive map of OIDC client secrets keyed by `oidc_idp_configs` map key. | `map(string)` (`sensitive`) | `{}` | no |
| `saml_idp_configs` | Map of inbound SAML Identity Provider configurations for Identity Platform. | `map(object({ display_name = optional(string) enabled = optional(bool, true) idp_entity_id = string sso_url = string sp_entity_id = string callback_uri = string idp_certificates = list(string) }))` | `{}` | no |
| `enable_data_access_audit_logs` | When true and audit_profile != minimal, enables Data Access Audit Logs for identitytoolkit.googleapis.com, run.googleapis.com, and (when enabled) firestore.googleapis.com. | `bool` | `true` | no |

## Outputs

| Name | Description |
|---|---|
| `app_env_vars` | Application runtime environment variables for AWS Cognito IDP, STS, and Microsoft Entra OIDC endpoints. |
| `cloud_run_sidecar_container` | Cloud Run v2 multi-container sidecar definition exposing HTTP :8094. |
| `k8s_native_sidecar_spec` | Hardened GKE 1.29+ native sidecar initContainer specification exposing HTTP :8094. |
| `internal_service_uri` | Deterministic VPC-internal Cloud Run service URI when deployment_topology == cloud_run_internal. |
| `stage2_sdk_config` | Stage 2 SDK configuration object for zero-downtime migration. |
| `gcp_resource_ids` | Merged GCP resource IDs provisioned by this module and _shared. |
| `cloud_run_service_uri` | Live GCP-assigned Cloud Run v2 service URI populated after apply. |
| `audit_log_bucket_id` | Provisioned Cloud Logging audit bucket ID. |
| `effective_labels` | Merged FinOps and governance labels. |
| `bridge_env_vars` | Resolved bridge runtime environment map. |
| `app_container_depends_on` | Cloud Run v2 app container depends_on list referencing the bridge sidecar container name in sidecar_spec topology, else empty list. |
| `k8s_termination_grace_period_seconds` | Recommended Kubernetes Pod terminationGracePeriodSeconds for GKE 1.29+ native sidecar pods in sidecar_spec topology, else null. |
| `tenant_ids` | Map of provisioned Identity Platform tenant resource IDs keyed by tenant key. |
| `oidc_idp_config_ids` | Map of provisioned Identity Platform inbound OIDC IdP config resource IDs. |
| `saml_idp_config_ids` | Map of provisioned Identity Platform inbound SAML IdP config resource IDs. |

## Testing

Run formatting, validation, and hermetic mock-provider `terraform test` checks from a temporary copy (or clean `.terraform/` afterwards) with zero GCP credentials required:

```bash
terraform fmt -check -recursive -diff terraform/
TMP_TF="$(mktemp -d)" && cp -R terraform/modules "$TMP_TF/modules"
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/identity-cognito-entra" init -backend=false -input=false -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/identity-cognito-entra" validate -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/identity-cognito-entra" test -no-color
rm -rf "$TMP_TF"
```

## Related Documentation

- [Shared Base Module (`../_shared/README.md`)](../_shared/README.md)
- [Terraform Modules Index (`../README.md`)](../README.md)
- [Terraform and Deployment Topologies (`03-terraform-and-deployment-topologies.md`)](../../../docs/architecture/03-terraform-and-deployment-topologies.md)
- [Identity and Audit Architecture (`06-identity-and-audit-architecture.md`)](../../../docs/architecture/06-identity-and-audit-architecture.md)
- [Identity Cognito & Entra Bridge Specification](../../../docs/specs/tier-2/03-identity-cognito-entra.md)

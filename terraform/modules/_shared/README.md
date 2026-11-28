# Composable Bridge Base Module (`terraform/modules/_shared`)

Shared foundational Terraform module composed by all Tier-1 and Tier-2 migration bridge modules in `terraform/modules/*`. It standardizes the 18 canonical inputs, 6 canonical outputs, hardened sidecar specifications, VPC-internal Cloud Run deployment, 3-mode identity/KMS helpers, Layer 4 immutable audit log buckets/sinks, FinOps labels, and least-privilege custom Pub/Sub Seek IAM roles.

See [`docs/architecture/03-terraform-and-deployment-topologies.md`](../../../docs/architecture/03-terraform-and-deployment-topologies.md) and [`docs/architecture/06-identity-and-audit-architecture.md`](../../../docs/architecture/06-identity-and-audit-architecture.md) for the complete architecture contract, or return to the [modules index](../README.md).

## Deployment Topologies

| `deployment_topology` | Compute Provisioned | Outputs Populated | Security Invariants |
|---|---|---|---|
| `"sidecar_spec"` *(default)* | None (emits container specs) | `cloud_run_sidecar_container`, `k8s_native_sidecar_spec`, `app_env_vars`, `stage2_sdk_config` | Strictly binds `127.0.0.1:<port>`; hardened distroless `securityContext` (`UID/GID 65532`, `readOnlyRootFilesystem`, `drop = ["ALL"]`, `RuntimeDefault` seccomp). |
| `"cloud_run_internal"` | `google_cloud_run_v2_service.internal` | `internal_service_uri` (plan-time deterministic), `cloud_run_service_uri` (apply-time live URI), `app_env_vars`, `stage2_sdk_config` | `INGRESS_TRAFFIC_INTERNAL_ONLY`, Direct VPC Egress (`vpc_network_id` required), **strictly rejects `auth_mode = "WORKLOAD_PASSTHROUGH"`**. |
| `"resources_only"` | None (Stage 2/3 sidecar retirement) | `stage2_sdk_config`, native `app_env_vars`, `gcp_resource_ids` | Retires Stage 1 proxy compute with zero state churn on backing GCP resources or audit sinks. |

> **Cloud Run Multi-Container Note:** In Cloud Run v2 multi-container services, only the ingress application container declares a `ports {}` block; the sidecar container omits `ports {}` and the application container declares `depends_on = [module.bridge.cloud_run_sidecar_container.name]`. The `cloud_run_sidecar_container.ports` field is exported for port discovery and probe wiring.

## Usage Examples

### 1. Child Bridge Composition (`sidecar_spec` Default)

```hcl
module "shared" {
  source = "../_shared"

  project_id          = var.project_id
  region              = var.region
  name_prefix         = var.name_prefix
  bridge_slug         = "aws-dynamodb"
  source_cloud        = "aws"
  deployment_topology = var.deployment_topology
  auth_mode           = var.auth_mode
  audit_profile       = var.audit_profile
  backend_profile     = var.backend_profile
  schema_mode         = var.schema_mode
  auto_provision_dev  = var.auto_provision_dev
  workload_sa_email   = var.workload_sa_email
  bridge_image_tag    = var.bridge_image_tag
  vpc_network_id      = var.vpc_network_id
  labels              = var.labels

  app_env_var_keys = ["AWS_ENDPOINT_URL_DYNAMODB", "AWS_ENDPOINT_URL_STS"]
  gcp_resource_ids = {
    firestore_database = google_firestore_database.default.id
  }
}
```

### 2. Standalone VPC-Internal Gateway (`cloud_run_internal`)

```hcl
module "shared" {
  source = "./terraform/modules/_shared"

  project_id                     = "my-gcp-project"
  region                         = "us-central1"
  name_prefix                    = "prod"
  bridge_slug                    = "secrets-config-kms"
  deployment_topology            = "cloud_run_internal"
  auth_mode                      = "FEDERATED_PRINCIPAL"
  vpc_network_id                 = "projects/my-gcp-project/global/networks/prod-vpc"
  workload_sa_email              = "bridge-sa@my-gcp-project.iam.gserviceaccount.com"
  audit_profile                  = "compliance_strict"
  immutable_audit_retention_days = 2555
  sts_session_kms_key_id         = "projects/my-gcp-project/locations/us-central1/keyRings/bridge/cryptoKeys/sts"
}
```

### 3. Stage 2 / Stage 3 Sidecar Retirement (`resources_only`)

```hcl
module "shared" {
  source = "./terraform/modules/_shared"

  project_id          = "my-gcp-project"
  region              = "us-central1"
  name_prefix         = "prod"
  bridge_slug         = "aws-dynamodb"
  deployment_topology = "resources_only"
  backend_profile     = "cloud-spanner"
  workload_sa_email   = "app-sa@my-gcp-project.iam.gserviceaccount.com"
}
```

## Canonical Interface Summary

- **18 Canonical Inputs:** `project_id`, `region`, `name_prefix`, `deployment_topology`, `auth_mode`, `workforce_identity_pool_id`, `oidc_jwks_uri`, `oidc_issuer`, `sts_session_kms_key_id`, `audit_profile`, `immutable_audit_retention_days`, `backend_profile`, `schema_mode`, `auto_provision_dev`, `workload_sa_email`, `bridge_image_tag`, `vpc_network_id`, `labels`.
- **6 Canonical Outputs:** `app_env_vars`, `cloud_run_sidecar_container`, `k8s_native_sidecar_spec`, `internal_service_uri`, `stage2_sdk_config`, `gcp_resource_ids`.
- **Supplementary Composition Outputs:** `cloud_run_service_uri` (live GCP-assigned Cloud Run URI populated after apply), `audit_log_bucket_id`, `pubsub_seek_role_name`, `effective_labels`, `bridge_env_vars`, `workforce_principal_set`.

## Unknown-at-Plan Sibling Resource Wiring (Single-Apply Composition)

When a child bridge module creates sibling resources in the same `terraform apply` (for example, `google_service_account.workload.email`, `google_kms_crypto_key.sts.id`, or `google_pubsub_subscription.orders.id`) and wires their plan-time-unknown attributes into `module.shared`:

- **3-State IAM Toggles (`enable_audit_log_writer_iam`, `enable_kms_sts_iam`, `enable_pubsub_seek_subscription_iam`)**:
  - `null` *(default)*: auto-detects from statically known `workload_sa_email` and `sts_session_kms_key_id`.
  - `true`: explicitly provisions the IAM binding in a single `terraform apply` without evaluating unknown attributes inside `count` (non-null requirements are enforced via `lifecycle { precondition }`, which Terraform defers cleanly to apply time).
  - `false`: skips the IAM binding without inspecting unknown `workload_sa_email` or `sts_session_kms_key_id` attributes.
- **Pub/Sub Seek Subscriptions (`pubsub_seek_subscription_ids`)**:
  - Backed by `count` (not `for_each`), so callers can pass either static subscription names or unknown-at-plan resource IDs (such as `[google_pubsub_subscription.orders.id]`). Duplicate identifiers are rejected by variable validation.

```hcl
module "shared" {
  source = "../_shared"

  project_id                          = var.project_id
  region                              = var.region
  workload_sa_email                   = google_service_account.workload.email
  sts_session_kms_key_id              = google_kms_crypto_key.sts.id
  enable_audit_log_writer_iam         = true
  enable_kms_sts_iam                  = true
  enable_pubsub_seek_role             = true
  enable_pubsub_seek_subscription_iam = true
  pubsub_seek_subscription_ids        = [google_pubsub_subscription.orders.id]
}
```

## Hermetic Verification (`$0`, Zero GCP Credentials)

```bash
terraform fmt -check -recursive -diff
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir=terraform/modules/_shared init -backend=false -input=false -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir=terraform/modules/_shared validate -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir=terraform/modules/_shared test -no-color
```

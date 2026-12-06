# `workflows-stepfunctions` Terraform Module

Composable Terraform module for the unified `workflows-stepfunctions` bridge (`ghcr.io/mdhedley/cloud-migration-bridges/workflows-stepfunctions:v0.5.0`, configurable via `bridge_image_registry` and `bridge_image_tag`). It provisions Google Cloud Workflows from transpiled `.workflows.yaml` definitions, optional Cloud Tasks Distributed Map fan-out queues, least-privilege Workflows and Cloud Tasks IAM bindings, Data Access Audit Logs, and Stage 1 / Stage 2 application wiring.

- **Source APIs Emulated:** AWS Step Functions (`AWSStepFunctions.*` / `AmazonStatesService.*`, executing ASL state machines transpiled via `bridge-asl-transpiler`), optional embedded AWS STS (`AWS_ENDPOINT_URL_STS` when `enable_sts_broker = true`), and optional Azure Logic Apps / Durable Functions HTTP trigger & webhook adapter (`AZURE_LOGICAPPS_TRIGGER_ENDPOINT` when `enable_azure_trigger_adapter = true`).
- **GCP Target Services:** Google Cloud Workflows (`workflows.googleapis.com`, `workflowexecutions.googleapis.com`) and optional Google Cloud Tasks (`cloudtasks.googleapis.com`) for Distributed Map fan-out.
- **Default Port:** HTTP `:8093` (overridable via `listen_port`).

## Requirements

| Name | Version |
|---|---|
| terraform | `>= 1.9.0` |
| google (`hashicorp/google`) | `>= 6.0.0, < 9.0.0` |

## Deployment Topologies & Safety Defaults

This module composes [`../_shared`](../_shared/README.md) and supports three `deployment_topology` modes:

- `sidecar_spec` *(default)*: Emits `cloud_run_sidecar_container` and `k8s_native_sidecar_spec` bound strictly to `127.0.0.1:8093`, and populates `AWS_ENDPOINT_URL_STATES`, `AWS_ENDPOINT_URL_STS` (when `enable_sts_broker = true`), and `AZURE_LOGICAPPS_TRIGGER_ENDPOINT` (when `enable_azure_trigger_adapter = true`) in `app_env_vars`.
- `cloud_run_internal`: Provisions a VPC-internal Cloud Run v2 service (`INGRESS_TRAFFIC_INTERNAL_ONLY`) with Direct VPC Egress (`vpc_network_id` is required). Combining `cloud_run_internal` with `auth_mode = "WORKLOAD_PASSTHROUGH"` is strictly rejected at `plan` time.
- `resources_only`: Retires Stage 1 proxy compute for Stage 2/3 migration, emitting `stage2_sdk_config` and `GCP_PROJECT_ID`/`GCP_REGION` in `app_env_vars` while preserving Cloud Workflows, Cloud Tasks queues, audit sinks, and IAM bindings.

> **Cloud Run Multi-Container Note:** In Cloud Run v2 multi-container services, only the ingress application container declares a `ports {}` block; the bridge sidecar omits `ports {}` and the application container declares `depends_on = module.workflows_bridge.app_container_depends_on` (referencing `cloud_run_sidecar_container.name`).

### Module-Specific Invariants

- **Least-Privilege Workflows & Tasks IAM:** Grants only `roles/workflows.invoker`, `roles/workflows.viewer`, and (when Distributed Map Cloud Tasks is active) `roles/cloudtasks.enqueuer` to `workload_sa_email` and `workforce_principal_set` (never `roles/workflows.admin`, `roles/cloudtasks.admin`, or `roles/editor`).
- **Cloud Tasks Distributed Map Queue:** Setting `enable_distributed_map_queue = true` or `backend_profile = "cloud-workflows-plus-cloud-tasks"` provisions `${var.name_prefix}-sfn-dist-map` with configurable rate limits (`distributed_map_max_dispatches_per_second = 500`, `distributed_map_max_concurrent_dispatches = 100`), exports `CLOUD_TASKS_QUEUE`, and enables `cloudtasks.googleapis.com` Data Access Audit Logs.
- **Execution Idempotency Window:** `execution_idempotency_ttl_days` defaults to `90` (matching AWS Step Functions Standard Workflows, enforced in `1..90`).

## Usage

When referencing this module from a local checkout, replace the Git `source` below with a relative path such as `./terraform/modules/workflows-stepfunctions`.

### 1. Loopback Sidecar with Transpiled Cloud Workflow (`sidecar_spec`)

```hcl
module "workflows_bridge" {
  source = "github.com/mdhedley/cloud-migration-bridges//terraform/modules/workflows-stepfunctions?ref=v0.5.0"

  project_id          = "my-gcp-project"
  region              = "us-central1"
  name_prefix         = "orders"
  deployment_topology = "sidecar_spec"
  auth_mode           = "FEDERATED_PRINCIPAL"
  workload_sa_email   = "app@my-gcp-project.iam.gserviceaccount.com"

  workflows = {
    order-saga = {
      description     = "Transpiled order saga workflow"
      source_contents = <<-YAML
        main:
          params: [input]
          steps:
            - ok:
                return: $${input}
      YAML
    }
  }
}
```

### 2. VPC-Internal Cloud Run Gateway with Distributed Map Queue (`cloud-workflows-plus-cloud-tasks`)

```hcl
module "workflows_bridge_fanout" {
  source = "github.com/mdhedley/cloud-migration-bridges//terraform/modules/workflows-stepfunctions?ref=v0.5.0"

  project_id          = "my-gcp-project"
  region              = "us-central1"
  name_prefix         = "fanout"
  deployment_topology = "cloud_run_internal"
  auth_mode           = "FEDERATED_PRINCIPAL"
  backend_profile     = "cloud-workflows-plus-cloud-tasks"
  vpc_network_id      = "projects/my-gcp-project/global/networks/prod-vpc"
  workload_sa_email   = "app@my-gcp-project.iam.gserviceaccount.com"

  distributed_map_max_dispatches_per_second = 500
  distributed_map_max_concurrent_dispatches = 100
}
```

## Architecture & Resources Provisioned

### Direct Resources (`main.tf`)

- `google_workflows_workflow.workflow`: Provisions Cloud Workflows named `${var.name_prefix}-${each.key}` from `var.workflows`, wired to `var.workload_sa_email` and `module.shared.effective_labels`.
- `google_cloud_tasks_queue.distributed_map[0]` *(when `enable_distributed_map_queue = true` or `backend_profile == "cloud-workflows-plus-cloud-tasks"`)*: Provisions `${var.name_prefix}-sfn-dist-map` with rate limits and Stackdriver logging (`sampling_ratio = 1.0` unless `audit_profile == "minimal"`).
- `google_project_iam_member.workflows_invoker` & `workflows_viewer`: Grants `roles/workflows.invoker` and `roles/workflows.viewer` to `workload_sa_email` and `workforce_principal_set` (when configured).
- `google_project_iam_member.cloudtasks_enqueuer` *(when Cloud Tasks fan-out is active)*: Grants `roles/cloudtasks.enqueuer`.

### Shared Base Resources (`module.shared` / `../_shared`)

- `google_cloud_run_v2_service.internal[0]` *(only when `deployment_topology == "cloud_run_internal"`)*: VPC-internal Cloud Run v2 service with Direct VPC Egress and `/healthz/ready` + `/healthz/live` probes on `:8093`.
- `google_logging_project_bucket_config.bridge_audit[0]`, `google_logging_project_sink.bridge_audit[0]`, and `google_project_iam_member.audit_sink_writer[0]` *(when `enable_immutable_audit_sink = true` and `audit_profile != "minimal"`)*.
- `google_project_iam_audit_config.data_access` *(when `enable_data_access_audit_logs = true` and `audit_profile != "minimal"`)*: Enables Data Access Audit Logs for `workflows.googleapis.com`, `workflowexecutions.googleapis.com`, and conditionally `cloudtasks.googleapis.com`.
- `google_project_iam_member.audit_log_writer[0]` *(when `audit_profile != "minimal"`)* and `google_kms_crypto_key_iam_member.sts_session_aead[0]` *(when `auth_mode == "FEDERATED_PRINCIPAL"` and `sts_session_kms_key_id != null`)*.

### Bridge Environment Configuration (`locals.tf`)

Exports `GCP_PROJECT_ID`, `GCP_REGION`, `ENABLE_STS_BROKER`, `ENABLE_AZURE_TRIGGER_ADAPTER`, `EXECUTION_IDEMPOTENCY_TTL_DAYS`, and conditionally `CLOUD_TASKS_QUEUE` into `bridge_env_vars`.

## Inputs

| Name | Description | Type | Default | Required |
|---|---|---|---|---|
| `project_id` | Target GCP Project ID hosting Cloud Workflows, Cloud Tasks queues, audit sinks, IAM bindings, and optional internal Cloud Run services. | `string` | `n/a` | yes |
| `region` | Primary GCP region (for example, us-central1) for Cloud Workflows, Cloud Tasks, and Cloud Run services. | `string` | `n/a` | yes |
| `name_prefix` | Naming prefix applied to managed resources for multi-environment isolation. | `string` | `"bridge"` | no |
| `deployment_topology` | Bridge deployment topology: sidecar_spec, cloud_run_internal, or resources_only. | `string` | `"sidecar_spec"` | no |
| `auth_mode` | 3-mode cryptographic caller identity: FEDERATED_PRINCIPAL, VERIFIED_HMAC_MAPPING, or WORKLOAD_PASSTHROUGH. | `string` | `"FEDERATED_PRINCIPAL"` | no |
| `workforce_identity_pool_id` | Optional GCP Workforce Identity Pool ID for FEDERATED_PRINCIPAL principalSubject attribution. | `string` | `null` | no |
| `oidc_jwks_uri` | Optional upstream IdP HTTPS OIDC JWKS URI. | `string` | `null` | no |
| `oidc_issuer` | Optional expected HTTPS OIDC issuer (iss) URL. | `string` | `null` | no |
| `sts_session_kms_key_id` | Optional Cloud KMS CryptoKey resource ID used to seal stateless AWS STS session tokens. | `string` | `null` | no |
| `audit_profile` | Cloud Audit Logs & Layer 4 bridge.audit.v1 profile: mutations_and_denials, compliance_strict, or minimal. | `string` | `"mutations_and_denials"` | no |
| `immutable_audit_retention_days` | Retention period in days (1-3650) for the Cloud Logging audit bucket. | `number` | `365` | no |
| `backend_profile` | Backing GCP profile: cloud-workflows-native or cloud-workflows-plus-cloud-tasks. | `string` | `"cloud-workflows-native"` | no |
| `schema_mode` | Data representation mode: BILINGUAL_NATIVE or STRICT_ENVELOPE. | `string` | `"BILINGUAL_NATIVE"` | no |
| `auto_provision_dev` | Enables AUTO_PROVISION_DEV=true for non-production/emulator environments. | `bool` | `false` | no |
| `workload_sa_email` | Optional existing workload GCP Service Account email granted least-privilege Cloud Workflows (and conditional Cloud Tasks) IAM bindings. | `string` | `null` | no |
| `bridge_image_tag` | Pinned immutable OCI image tag or sha256 digest for the distroless workflows-stepfunctions container. | `string` | `"v0.5.0"` | no |
| `vpc_network_id` | VPC network resource ID required when deployment_topology is cloud_run_internal. | `string` | `null` | no |
| `labels` | User GCP resource labels applied to managed resources. | `map(string)` | `{}` | no |
| `bridge_image_registry` | OCI image registry prefix for the bridge container image. | `string` | `"ghcr.io/mdhedley/cloud-migration-bridges"` | no |
| `listen_port` | Optional override for the bridge HTTP listen port (defaults to 8093 from _shared port map). | `number` | `null` | no |
| `enable_immutable_audit_sink` | When true and audit_profile != minimal, provisions the Cloud Logging audit bucket and sink. | `bool` | `true` | no |
| `allow_destructive_dev` | Enables ALLOW_DESTRUCTIVE_DEV=true for ephemeral dev teardown. | `bool` | `false` | no |
| `audit_log_raw_keys` | When true, logs raw identifiers in Layer 4 audit events. | `bool` | `false` | no |
| `audit_read_sample_rate` | Read sampling rate in [0.0, 1.0] for Layer 4 audit logs. | `number` | `0` | no |
| `oidc_audiences` | Optional list of accepted OIDC aud claim values. | `list(string)` | `[]` | no |
| `direct_path_enabled` | When true, sets GOOGLE_CLOUD_ENABLE_DIRECT_PATH_XDS=true. | `bool` | `false` | no |
| `workflows` | Map of Cloud Workflows definitions (typically compiled from ASL via bridge-asl-transpiler) to provision. | `map(object({ source_contents = string description = optional(string) call_log_level = optional(string, "LOG_ERRORS_ONLY") crypto_key_name = optional(string) execution_history_level = optional(string) }))` | `{}` | no |
| `enable_distributed_map_queue` | When true (or when backend_profile == cloud-workflows-plus-cloud-tasks), provisions a Cloud Tasks queue for high-fanout Distributed Map workloads. | `bool` | `false` | no |
| `distributed_map_max_dispatches_per_second` | Cloud Tasks queue max_dispatches_per_second rate limit for Distributed Map fan-out. | `number` | `500` | no |
| `distributed_map_max_concurrent_dispatches` | Cloud Tasks queue max_concurrent_dispatches limit for Distributed Map fan-out. | `number` | `100` | no |
| `enable_sts_broker` | Enables the built-in AWS STS AssumeRole/AssumeRoleWithWebIdentity endpoint on :8093. | `bool` | `true` | no |
| `enable_azure_trigger_adapter` | Enables the Azure Logic Apps / Durable Functions HTTP trigger & webhook adapter on :8093. | `bool` | `true` | no |
| `execution_idempotency_ttl_days` | Execution name idempotency window in days (AWS Step Functions standard is 90 days). | `number` | `90` | no |
| `enable_data_access_audit_logs` | When true and audit_profile != minimal, enables Data Access Audit Logs for workflows.googleapis.com, workflowexecutions.googleapis.com, and (when enabled) cloudtasks.googleapis.com. | `bool` | `true` | no |

## Outputs

| Name | Description |
|---|---|
| `app_env_vars` | Application runtime environment variables for AWS Step Functions, STS, and Azure Logic Apps / Durable Functions triggers. |
| `cloud_run_sidecar_container` | Cloud Run v2 multi-container sidecar definition exposing HTTP :8093. |
| `k8s_native_sidecar_spec` | Hardened GKE 1.29+ native sidecar initContainer specification exposing HTTP :8093. |
| `internal_service_uri` | Deterministic VPC-internal Cloud Run service URI when deployment_topology == cloud_run_internal. |
| `stage2_sdk_config` | Stage 2 SDK configuration object for zero-downtime migration. |
| `gcp_resource_ids` | Merged GCP resource IDs provisioned by this module and _shared. |
| `cloud_run_service_uri` | Live GCP-assigned Cloud Run v2 service URI populated after apply. |
| `audit_log_bucket_id` | Provisioned Cloud Logging audit bucket ID. |
| `effective_labels` | Merged FinOps and governance labels. |
| `bridge_env_vars` | Resolved bridge runtime environment map. |
| `app_container_depends_on` | Cloud Run v2 app container depends_on list referencing the bridge sidecar container name in sidecar_spec topology, else empty list. |
| `k8s_termination_grace_period_seconds` | Recommended Kubernetes Pod terminationGracePeriodSeconds for GKE 1.29+ native sidecar pods in sidecar_spec topology, else null. |
| `workflow_ids` | Map of provisioned Google Cloud Workflows resource IDs keyed by workflow name. |
| `distributed_map_queue_id` | Provisioned Cloud Tasks queue resource ID when enable_distributed_map_queue or cloud-workflows-plus-cloud-tasks is active, else null. |

## Testing

Run formatting, validation, and hermetic mock-provider `terraform test` checks from a temporary copy (or clean `.terraform/` afterwards) with zero GCP credentials required:

```bash
terraform fmt -check -recursive -diff terraform/
TMP_TF="$(mktemp -d)" && cp -R terraform/modules "$TMP_TF/modules"
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/workflows-stepfunctions" init -backend=false -input=false -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/workflows-stepfunctions" validate -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/workflows-stepfunctions" test -no-color
rm -rf "$TMP_TF"
```

## Related Documentation

- [Shared Base Module (`../_shared/README.md`)](../_shared/README.md)
- [Terraform Modules Index (`../README.md`)](../README.md)
- [Terraform and Deployment Topologies (`03-terraform-and-deployment-topologies.md`)](../../../docs/architecture/03-terraform-and-deployment-topologies.md)
- [Identity and Audit Architecture (`06-identity-and-audit-architecture.md`)](../../../docs/architecture/06-identity-and-audit-architecture.md)
- [Workflows & Step Functions Bridge Specification](../../../docs/specs/tier-2/02-workflows-stepfunctions.md)

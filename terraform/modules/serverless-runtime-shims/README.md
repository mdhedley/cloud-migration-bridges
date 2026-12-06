# `serverless-runtime-shims` Terraform Module

Composable Terraform module for the `serverless-runtime-shims` bridge (`ghcr.io/mdhedley/cloud-migration-bridges/serverless-runtime-shims:<bridge_image_tag>`, default `v0.5.0`). It provisions Eventarc triggers, Pub/Sub Push subscriptions, Cloud Scheduler jobs, least-privilege invoker/receiver IAM bindings, and dual-port Stage 1 / Stage 2 wiring for AWS Lambda and Azure Functions workloads.

- **Source Runtimes & APIs Emulated:** AWS Lambda (`aws-lambda`, including the AWS Lambda Runtime/Extensions/Telemetry API, synchronous HTTP events `APIGW_V2`/`APIGW_V1`/`ALB`/`FUNCTION_URL`, and asynchronous `SQS`/`SNS`/`KINESIS` envelopes) and Azure Functions (`azure-functions`).
- **GCP Target Services:** Cloud Run (`run.googleapis.com`), Eventarc (`eventarc.googleapis.com`), Cloud Pub/Sub Push (`pubsub.googleapis.com`), Cloud Scheduler (`cloudscheduler.googleapis.com`), and optional Cloud Tasks (`cloudrun-cloudtasks-long-async` profile).
- **Default Ports:** Primary HTTP/CloudEvents ingress **`:8080`** (overridable via `listen_port`) + internal AWS Lambda Runtime/Extensions/Telemetry API loopback **`:9001`** (`lambda_runtime_listen_addr`, default `"127.0.0.1:9001"`).

## Requirements

| Name | Version |
|---|---|
| terraform | `>= 1.9.0` |
| google (`hashicorp/google`) | `>= 6.0.0, < 9.0.0` |

## Deployment Topologies & Safety Defaults

This module composes [`../_shared`](../_shared/README.md) and supports three `deployment_topology` modes:

- `sidecar_spec` *(default)*: Emits `cloud_run_sidecar_container` and `k8s_native_sidecar_spec` exposing HTTP `:8080` on `127.0.0.1:8080`, binds `LAMBDA_RUNTIME_LISTEN_ADDR` to `127.0.0.1:9001`, and populates `SERVERLESS_SHIM_ENDPOINT` and `AWS_LAMBDA_RUNTIME_API` in `app_env_vars`.
- `cloud_run_internal`: Provisions a VPC-internal Cloud Run v2 service (`INGRESS_TRAFFIC_INTERNAL_ONLY`) with Direct VPC Egress (`vpc_network_id` is required) and routes Eventarc, Pub/Sub Push, and Cloud Scheduler triggers to the internal service. Combining `cloud_run_internal` with `auth_mode = "WORKLOAD_PASSTHROUGH"` is strictly rejected at `plan` time.
- `resources_only`: Retires Stage 1 proxy compute for Stage 2/3 migration, emitting `stage2_sdk_config` and native `app_env_vars` (`GCP_PROJECT_ID`, `GCP_REGION`, `AWS_LAMBDA_RUNTIME_API`) while preserving triggers and IAM bindings.

> **Cloud Run Multi-Container Note:** In Cloud Run v2 multi-container services, only the ingress application container declares a `ports {}` block; the bridge sidecar omits `ports {}` and the application container declares `depends_on = module.serverless_shim.app_container_depends_on` (referencing `cloud_run_sidecar_container.name`).

### Module-Specific Invariants

- **Concurrency Safe Defaults (`effective_max_concurrency`):** `max_instance_request_concurrency` defaults to `1` when `source_runtime = "aws-lambda"` (preventing single-threaded Lambda global state races) and `80` when `source_runtime = "azure-functions"`.
- **Serverless Billing & Cold-Start Defaults:** `sidecar_cpu_idle = true` and `sidecar_startup_cpu_boost = true` by default to match request-scoped serverless billing and minimize `INIT` latency.
- **Pub/Sub Push Ack-Deadline Invariant:** `pubsub_push` triggers strictly enforce `timeout_seconds <= 580` and `ack_deadline_seconds >= timeout_seconds + 10` (capped at Pub/Sub's `600s` maximum) to prevent duplicate message redelivery during long invocations.
- **Loopback-Only Lambda Runtime API:** `lambda_runtime_listen_addr` must bind strictly to loopback (`127.0.0.1:<port>`, `[::1]:<port>`, or `localhost:<port>`).
- **Least-Privilege Trigger IAM:** Grants `roles/run.invoker` (`cloud_run_internal` with triggers) and `roles/eventarc.eventReceiver` (Eventarc triggers) when `workload_sa_email` is provided.

## Usage

When referencing this module from a local checkout, replace the Git `source` below with a relative path such as `./terraform/modules/serverless-runtime-shims`.

### 1. AWS Lambda Loopback Sidecar (`sidecar_spec`)

```hcl
module "serverless_shim" {
  source = "github.com/mdhedley/cloud-migration-bridges//terraform/modules/serverless-runtime-shims?ref=v0.5.0"

  project_id          = "my-gcp-project"
  region              = "us-central1"
  name_prefix         = "orders"
  deployment_topology = "sidecar_spec"
  auth_mode           = "FEDERATED_PRINCIPAL"
  source_runtime      = "aws-lambda"
  http_format         = "APIGW_V2"
  timeout_seconds     = 300
  workload_sa_email   = "shim-runner@my-gcp-project.iam.gserviceaccount.com"
}
```

### 2. VPC-Internal Cloud Run Service with Eventarc, Pub/Sub Push & Scheduler Triggers (`cloud_run_internal`)

```hcl
module "serverless_shim_triggers" {
  source = "github.com/mdhedley/cloud-migration-bridges//terraform/modules/serverless-runtime-shims?ref=v0.5.0"

  project_id          = "my-gcp-project"
  region              = "us-central1"
  name_prefix         = "orders"
  deployment_topology = "cloud_run_internal"
  auth_mode           = "FEDERATED_PRINCIPAL"
  vpc_network_id      = "projects/my-gcp-project/global/networks/prod-vpc"
  workload_sa_email   = "shim-runner@my-gcp-project.iam.gserviceaccount.com"
  timeout_seconds     = 300

  triggers = {
    s3_upload = {
      type   = "gcs_finalized"
      bucket = "demo-uploads"
    }
    firestore_orders = {
      type = "firestore_written"
    }
    sqs_orders = {
      type                  = "pubsub_push"
      shim_target           = "SQS"
      topic_name            = "orders-topic"
      ack_deadline_seconds  = 310
      dead_letter_topic     = "projects/my-gcp-project/topics/orders-dlq"
      max_delivery_attempts = 5
    }
    nightly = {
      type = "schedule"
      cron = "0 2 * * *"
    }
  }
}
```

## Architecture & Resources Provisioned

### Direct Resources (`main.tf`)

- `google_eventarc_trigger.eventarc` *(for `gcs_finalized`, `firestore_written`, and `eventarc_custom` triggers)*: Routes GCS object finalized, Firestore document written, or custom CloudEvents to the Cloud Run service (`cloud_run_internal`) or HTTP endpoint.
- `google_pubsub_subscription.push` *(for `pubsub_push` triggers)*: Configures Pub/Sub push subscriptions with validated `ack_deadline_seconds`, OIDC token authentication (`workload_sa_email`), and optional `dead_letter_policy`.
- `google_cloud_scheduler_job.cron` *(for `schedule` triggers)*: Creates HTTP `POST` Cloud Scheduler jobs with optional OIDC token authentication.
- `google_cloud_run_v2_service_iam_member.oidc_invoker[0]` *(when `cloud_run_internal`, `workload_sa_email != null`, and `length(var.triggers) > 0`)*: Grants `roles/run.invoker`.
- `google_project_iam_member.eventarc_receiver[0]` *(when `workload_sa_email != null` and Eventarc triggers exist)*: Grants `roles/eventarc.eventReceiver`.

### Shared Base Resources (`module.shared` / `../_shared`)

- `google_cloud_run_v2_service.internal[0]` *(only when `deployment_topology == "cloud_run_internal"`)*: VPC-internal Cloud Run v2 service configured with `max_instance_request_concurrency = effective_max_concurrency` (`1` for `aws-lambda`, `80` for `azure-functions`) and `/healthz/ready` + `/healthz/live` probes on `:8080`.
- `google_logging_project_bucket_config.bridge_audit[0]`, `google_logging_project_sink.bridge_audit[0]`, and `google_project_iam_member.audit_sink_writer[0]` *(when `enable_immutable_audit_sink = true` and `audit_profile != "minimal"`)*.
- `google_project_iam_audit_config.data_access` *(when `audit_profile != "minimal"`)*: Enables Data Access Audit Logs for `audit_config_services` (defaults to `run.googleapis.com`, `eventarc.googleapis.com`, and `pubsub.googleapis.com`).
- `google_project_iam_member.audit_log_writer[0]` *(when `audit_profile != "minimal"`)* and `google_kms_crypto_key_iam_member.sts_session_aead[0]` *(when `auth_mode == "FEDERATED_PRINCIPAL"` and `sts_session_kms_key_id != null`)*.

### Bridge Environment Configuration (`locals.tf`)

Exports `LAMBDA_RUNTIME_LISTEN_ADDR`, `SHIM_SOURCE_RUNTIME`, `SHIM_HTTP_FORMAT`, `SHIM_PUBSUB_TARGET`, `SHIM_TIMEOUT_SECONDS`, and `SHIM_MAX_CONCURRENCY` into `bridge_env_vars`.

## Inputs

| Name | Description | Type | Default | Required |
|---|---|---|---|---|
| `project_id` | Target GCP Project ID hosting Cloud Run, Eventarc, Pub/Sub Push, Cloud Scheduler, audit sinks, and IAM bindings. | `string` | `n/a` | yes |
| `region` | Primary GCP region (for example, us-central1) for Cloud Run, Eventarc, and Cloud Scheduler resources. | `string` | `n/a` | yes |
| `name_prefix` | Naming prefix applied to managed resources for multi-environment isolation. | `string` | `"bridge"` | no |
| `deployment_topology` | Bridge deployment topology: sidecar_spec, cloud_run_internal, or resources_only. | `string` | `"sidecar_spec"` | no |
| `auth_mode` | 3-mode cryptographic caller identity: FEDERATED_PRINCIPAL, VERIFIED_HMAC_MAPPING, or WORKLOAD_PASSTHROUGH. | `string` | `"FEDERATED_PRINCIPAL"` | no |
| `workforce_identity_pool_id` | Optional GCP Workforce Identity Pool ID for FEDERATED_PRINCIPAL principalSubject attribution. | `string` | `null` | no |
| `oidc_jwks_uri` | Optional upstream IdP HTTPS OIDC JWKS URI. | `string` | `null` | no |
| `oidc_issuer` | Optional expected HTTPS OIDC issuer (iss) URL. | `string` | `null` | no |
| `sts_session_kms_key_id` | Optional Cloud KMS CryptoKey resource ID used to seal stateless session keys. | `string` | `null` | no |
| `audit_profile` | Cloud Audit Logs & Layer 4 bridge.audit.v1 profile: mutations_and_denials, compliance_strict, or minimal. | `string` | `"mutations_and_denials"` | no |
| `immutable_audit_retention_days` | Retention period in days (1-3650) for the Cloud Logging audit bucket. | `number` | `365` | no |
| `backend_profile` | Backing GCP execution profile: cloud-run-eventarc, cloudrun-cloudtasks-long-async, or pubsub. | `string` | `"cloud-run-eventarc"` | no |
| `schema_mode` | Data representation mode: BILINGUAL_NATIVE or STRICT_ENVELOPE. | `string` | `"BILINGUAL_NATIVE"` | no |
| `auto_provision_dev` | Enables AUTO_PROVISION_DEV=true for non-production/emulator environments. | `bool` | `false` | no |
| `workload_sa_email` | Optional existing workload GCP Service Account email granted least-privilege OIDC invoker and event receiver IAM bindings. | `string` | `null` | no |
| `bridge_image_tag` | Pinned immutable OCI image tag or sha256 digest for the distroless serverless-runtime-shims container. | `string` | `"v0.5.0"` | no |
| `vpc_network_id` | VPC network resource ID required when deployment_topology is cloud_run_internal. | `string` | `null` | no |
| `labels` | User GCP resource labels applied to managed resources. | `map(string)` | `{}` | no |
| `source_runtime` | Source serverless runtime: aws-lambda (defaults max_instance_request_concurrency=1) or azure-functions. | `string` | `"aws-lambda"` | no |
| `max_instance_request_concurrency` | Maximum concurrent requests per Cloud Run instance. When null, safely defaults to 1 for aws-lambda and 80 for azure-functions. | `number` | `null` | no |
| `timeout_seconds` | Function invocation timeout in seconds (1-3600). Pub/Sub push triggers enforce timeout_seconds <= 580 and ack_deadline_seconds >= timeout_seconds + 10. | `number` | `300` | no |
| `http_format` | Default synchronous HTTP event envelope: APIGW_V2, APIGW_V1, ALB, or FUNCTION_URL. | `string` | `"APIGW_V2"` | no |
| `pubsub_target` | Default Pub/Sub push event envelope: SQS, SNS, or KINESIS. | `string` | `"SQS"` | no |
| `lambda_runtime_listen_addr` | Loopback listen address for the internal AWS Lambda Runtime/Extensions/Telemetry API (:9001). | `string` | `"127.0.0.1:9001"` | no |
| `triggers` | Declarative Eventarc, Pub/Sub Push, and Cloud Scheduler triggers bound to the serverless shim. | `map(object({ type = string bucket = optional(string, null) database = optional(string, "(default)") document_pattern = optional(string, null) event_type = optional(string, null) topic_name = optional(string, null) shim_target = optional(string, null) ack_deadline_seconds = optional(number, null) dead_letter_topic = optional(string, null) max_delivery_attempts = optional(number, 5) cron = optional(string, null) time_zone = optional(string, "Etc/UTC") target_path = optional(string, "/") target_uri = optional(string, null) }))` | `{}` | no |
| `listen_port` | Optional override for bridge HTTP listen port (defaults to canonical port 8080 in _shared). | `number` | `null` | no |
| `sidecar_cpu_idle` | Request-scoped CPU throttling between invocations (true by default to match serverless billing). | `bool` | `true` | no |
| `sidecar_startup_cpu_boost` | Enables Cloud Run startup_cpu_boost during INIT phase. | `bool` | `true` | no |
| `enable_immutable_audit_sink` | When true and audit_profile != minimal, provisions immutable Cloud Logging audit bucket and sink. | `bool` | `true` | no |
| `allow_destructive_dev` | Enables ALLOW_DESTRUCTIVE_DEV=true for ephemeral dev/emulator teardown. | `bool` | `false` | no |
| `audit_log_raw_keys` | When true, emits raw keys instead of salted SHA-256 keyHash in audit logs. | `bool` | `false` | no |
| `audit_read_sample_rate` | Sampling rate in [0.0, 1.0] for Layer 4 audit read logs. | `number` | `0` | no |
| `audit_config_services` | Optional override list of GCP API service names for Data Access Audit Logs. | `list(string)` | `[]` | no |
| `oidc_audiences` | Optional list of accepted OIDC aud claim values. | `list(string)` | `[]` | no |
| `direct_path_enabled` | When true, enables gRPC DirectPath-xDS transport. | `bool` | `false` | no |

## Outputs

| Name | Description |
|---|---|
| `app_env_vars` | Application runtime environment variables (SERVERLESS_SHIM_ENDPOINT, AWS_LAMBDA_RUNTIME_API, or Stage 2 native config). |
| `cloud_run_sidecar_container` | Cloud Run v2 multi-container sidecar definition. |
| `k8s_native_sidecar_spec` | Hardened GKE 1.29+ native sidecar initContainer specification. |
| `internal_service_uri` | Deterministic VPC-internal Cloud Run service URI when deployment_topology == cloud_run_internal. |
| `stage2_sdk_config` | Stage 2 SDK configuration object for zero-downtime migration. |
| `gcp_resource_ids` | Merged GCP resource IDs provisioned by this module and _shared. |
| `cloud_run_service_uri` | Live Cloud Run v2 service URI populated after apply. |
| `audit_log_bucket_id` | Provisioned Cloud Logging audit bucket ID. |
| `effective_labels` | Merged FinOps and governance labels. |
| `bridge_env_vars` | Resolved bridge runtime environment map. |
| `app_container_depends_on` | Cloud Run v2 app container depends_on list referencing the bridge sidecar container name in sidecar_spec topology, else empty list. |
| `k8s_termination_grace_period_seconds` | Recommended Kubernetes Pod terminationGracePeriodSeconds for GKE 1.29+ native sidecar pods in sidecar_spec topology, else null. |
| `effective_max_concurrency` | Resolved Cloud Run max_instance_request_concurrency (defaults to 1 for aws-lambda, 80 for azure-functions). |

## Testing

Run formatting, validation, and hermetic mock-provider `terraform test` checks from a temporary copy (or clean `.terraform/` afterwards) with zero GCP credentials required:

```bash
terraform fmt -check -recursive -diff terraform/
TMP_TF="$(mktemp -d)" && cp -R terraform/modules "$TMP_TF/modules"
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/serverless-runtime-shims" init -backend=false -input=false -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/serverless-runtime-shims" validate -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/serverless-runtime-shims" test -no-color
rm -rf "$TMP_TF"
```

## Related Documentation

- [Shared Base Module (`../_shared/README.md`)](../_shared/README.md)
- [Terraform Modules Index (`../README.md`)](../README.md)
- [Terraform and Deployment Topologies (`03-terraform-and-deployment-topologies.md`)](../../../docs/architecture/03-terraform-and-deployment-topologies.md)
- [Identity and Audit Architecture (`06-identity-and-audit-architecture.md`)](../../../docs/architecture/06-identity-and-audit-architecture.md)
- [Serverless Runtime Shims Bridge Specification](../../../docs/specs/tier-1/12-serverless-runtime-shims.md)

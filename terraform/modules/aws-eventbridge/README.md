# AWS EventBridge Bridge Terraform Module (`terraform/modules/aws-eventbridge`)

Provisions **Google Cloud Eventarc Advanced** (`google_eventarc_message_bus`, `google_eventarc_pipeline`, `google_eventarc_enrollment`), optional Pub/Sub hybrid bus and archive topics, least-privilege IAM bindings, and Stage 1/2/3 wiring for the `aws-eventbridge` migration bridge (`ghcr.io/mdhedley/cloud-migration-bridges/aws-eventbridge:v0.5.1`, default HTTP port `:8085`). Emits `AWS_ENDPOINT_URL_EVENTBRIDGE` and `AWS_ENDPOINT_URL_STS` in `app_env_vars`.

See [`../_shared/README.md`](../_shared/README.md) for base module invariants, [`../../../docs/specs/tier-1/05-aws-eventbridge.md`](../../../docs/specs/tier-1/05-aws-eventbridge.md) for the service specification, [`../../../docs/architecture/03-terraform-and-deployment-topologies.md`](../../../docs/architecture/03-terraform-and-deployment-topologies.md) and [`../../../docs/architecture/06-identity-and-audit-architecture.md`](../../../docs/architecture/06-identity-and-audit-architecture.md) for deployment and security architecture, or return to the [modules index](../README.md).

## Requirements

| Name | Version |
|---|---|
| `terraform` | `>= 1.9.0` |
| `google` (`hashicorp/google`) | `>= 6.0.0, < 9.0.0` |

## Usage

```hcl
module "events_bridge" {
  source = "github.com/mdhedley/cloud-migration-bridges//terraform/modules/aws-eventbridge?ref=v0.5.1"

  project_id          = "my-gcp-project"
  region              = "us-central1"
  name_prefix         = "orders"
  deployment_topology = "sidecar_spec"
  auth_mode           = "FEDERATED_PRINCIPAL"
  workload_sa_email   = "orders-app@my-gcp-project.iam.gserviceaccount.com"
  enable_gcs_archive  = true

  event_buses = {
    default = {
      backend_mode = "eventarc_advanced"
    }
    firehose = {
      backend_mode = "pubsub_hybrid"
    }
  }

  rules = {
    orders-rule = {
      event_bus_name = "default"
      event_pattern_json = jsonencode({
        source        = ["com.acme.orders"]
        "detail-type" = ["Order Completed"]
        detail = {
          sku = [{ prefix = "PRO-" }]
        }
      })
      enabled = true
      targets = [
        {
          id                            = "http-receiver"
          type                          = "cloud_run"
          uri                           = "https://orders-receiver-demo.run.app/events"
          enable_aws_envelope_transform = true
          max_retry_attempts            = 7
        }
      ]
    }
  }
}
```

> **Note:** Only `project_id` and `region` are required. For local monorepo composition, set `source = "./terraform/modules/aws-eventbridge"`. Three `deployment_topology` modes are supported via `../_shared`: `sidecar_spec` *(default, binds `127.0.0.1:8085`)*, `cloud_run_internal` *(provisions an internal VPC Cloud Run service; requires `vpc_network_id` and forbids `auth_mode = "WORKLOAD_PASSTHROUGH"`)*, and `resources_only` *(Stage 2/3 sidecar retirement)*.

## Architecture & Resources Provisioned

- **Eventarc Advanced & Pub/Sub Hybrid Buses**:
  - `google_eventarc_message_bus.bus`: Provisioned for each `event_buses` entry with `backend_mode = "eventarc_advanced"` (supports optional CMEK via `kms_key_name` or `sts_session_kms_key_id`).
  - `google_pubsub_topic.hybrid_bus`: Provisioned for each `event_buses` entry with `backend_mode = "pubsub_hybrid"`.
  - `google_pubsub_topic.archive`: Optional archive topic provisioned when `enable_gcs_archive = true`.
- **Rule Compilation & Target Pipelines**:
  - `google_eventarc_pipeline.target`: Provisioned per rule target on `eventarc_advanced` buses, supporting `pubsub`, `workflows`, `http`, and `cloud_run` destinations, optional AWS EventBridge envelope mediation (`enable_aws_envelope_transform`), and retry policies (`max_retry_attempts`).
  - `google_eventarc_enrollment.rule_target`: Compiles AWS `event_pattern_json` in pure HCL into Eventarc CEL `cel_match` expressions (exported in `compiled_cel_expressions`; sets `cel_match = "false"` when `enabled = false`).
- **Least-Privilege IAM (when `workload_sa_email` is set)**:
  - `google_project_iam_member.eventarc_publisher` (`roles/eventarc.publisher`) and `google_project_iam_member.eventarc_viewer` (`roles/eventarc.viewer`) when Eventarc buses are configured.
  - `google_pubsub_topic_iam_member.hybrid_publisher` (`roles/pubsub.publisher`) on each `pubsub_hybrid` topic.
- **Shared Foundation (`module.shared` -> `../_shared`)**: Composes `../_shared` (`enable_pubsub_seek_role = false`) for sidecar specs, optional `cloud_run_internal` service, Layer 4 audit sinks, Data Access audit configs (`eventarc.googleapis.com`, `eventarcpublishing.googleapis.com`, and `pubsub.googleapis.com` when hybrid/archive topics are enabled), and STS Cloud KMS IAM.

## Inputs

| Name | Description | Type | Default | Required |
|---|---|---|---|---|
| `project_id` | Target GCP Project ID hosting Eventarc Message Buses, Enrollments, Pipelines, Pub/Sub topics, audit sinks, and optional internal Cloud Run services. | `string` | `n/a` | yes |
| `region` | Primary GCP region (for example, us-central1) for Eventarc Message Buses, Pipelines, and Cloud Run services. | `string` | `n/a` | yes |
| `name_prefix` | Naming prefix applied to managed resources for multi-environment isolation. | `string` | `"bridge"` | no |
| `deployment_topology` | Bridge deployment topology: sidecar_spec, cloud_run_internal, or resources_only. | `string` | `"sidecar_spec"` | no |
| `auth_mode` | 3-mode cryptographic caller identity: FEDERATED_PRINCIPAL, VERIFIED_HMAC_MAPPING, or WORKLOAD_PASSTHROUGH. | `string` | `"FEDERATED_PRINCIPAL"` | no |
| `workforce_identity_pool_id` | Optional GCP Workforce Identity Pool ID for FEDERATED_PRINCIPAL principalSubject attribution. | `string` | `null` | no |
| `oidc_jwks_uri` | Optional upstream IdP HTTPS OIDC JWKS URI. | `string` | `null` | no |
| `oidc_issuer` | Optional expected HTTPS OIDC issuer (iss) URL. | `string` | `null` | no |
| `sts_session_kms_key_id` | Optional Cloud KMS CryptoKey resource ID used to seal stateless session keys and Eventarc buses/pipelines. | `string` | `null` | no |
| `audit_profile` | Cloud Audit Logs & Layer 4 bridge.audit.v1 profile: mutations_and_denials, compliance_strict, or minimal. | `string` | `"mutations_and_denials"` | no |
| `immutable_audit_retention_days` | Retention period in days (1-3650) for the Cloud Logging audit bucket. | `number` | `365` | no |
| `backend_profile` | Backing GCP messaging profile: eventarc-advanced, pubsub-hybrid, eventarc-pubsub-ordered, or pubsub. | `string` | `"eventarc-advanced"` | no |
| `schema_mode` | Data representation mode: BILINGUAL_NATIVE or STRICT_ENVELOPE. | `string` | `"BILINGUAL_NATIVE"` | no |
| `auto_provision_dev` | Enables AUTO_PROVISION_DEV=true for non-production/emulator environments. | `bool` | `false` | no |
| `workload_sa_email` | Optional existing workload GCP Service Account email granted least-privilege IAM bindings. | `string` | `null` | no |
| `bridge_image_tag` | Pinned immutable OCI image tag or sha256 digest for the distroless aws-eventbridge container. | `string` | `"v0.5.1"` | no |
| `vpc_network_id` | VPC network resource ID required when deployment_topology is cloud_run_internal. | `string` | `null` | no |
| `labels` | User GCP resource labels applied to managed resources. | `map(string)` | `{}` | no |
| `event_buses` | Map of EventBridge logical bus names to Eventarc Message Bus / Pub/Sub Hybrid configurations. | `map(object({ backend_mode = optional(string, "eventarc_advanced"), kms_key_name = optional(string, null), display_name = optional(string, null) }))` | `{}` | no |
| `rules` | Map of EventBridge rules compiled into Eventarc CEL Enrollments and Pipelines. Note: targets[*].dlq_topic is reserved metadata for schema compatibility (google_eventarc_pipeline configures delivery retries via retry_policy). | `map(object({ event_bus_name = optional(string, "default"), event_pattern_json = optional(string, null), enabled = optional(bool, true), description = optional(string, null), targets = optional(list(object({ id = string, type = optional(string, "http"), uri = string, enable_aws_envelope_transform = optional(bool, false), dlq_topic = optional(string, null), max_retry_attempts = optional(number, 5) })), []) }))` | `{}` | no |
| `max_put_events_bytes` | Maximum PutEvents batch byte size enforced by Stage 1 bridge (default 262144 = 256 KiB). | `number` | `262144` | no |
| `enable_gcs_archive` | When true, provisions a Pub/Sub archive topic for EventBridge event replay/export. | `bool` | `false` | no |
| `listen_port` | Optional override for bridge HTTP listen port (defaults to canonical port 8085 in _shared). | `number` | `null` | no |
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
| `app_env_vars` | Application runtime environment variables (AWS_ENDPOINT_URL_EVENTBRIDGE, AWS_ENDPOINT_URL_STS, or Stage 2 native config). |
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
| `message_bus_ids` | Map of logical EventBridge bus names to provisioned Eventarc Message Bus or Pub/Sub Topic resource IDs. |
| `compiled_cel_expressions` | Deterministic map showing each rule's AWS EventPattern compiled into an Eventarc CEL expression. |

## Testing

The module test suite (`tests/module.tftest.hcl`) uses Terraform's mock provider and runs with `$0` GCP spend and zero cloud credentials:

```bash
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir=terraform/modules/aws-eventbridge init -backend=false -input=false -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir=terraform/modules/aws-eventbridge validate -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir=terraform/modules/aws-eventbridge test -no-color
```

If running directly inside a repository checkout, remove `terraform/modules/aws-eventbridge/.terraform/` and `terraform/modules/aws-eventbridge/.terraform.lock.hcl` afterward (or run `make test-unit`, which executes in an isolated temporary copy).

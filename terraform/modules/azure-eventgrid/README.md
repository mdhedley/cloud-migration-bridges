# Azure Event Grid Bridge (`terraform/modules/azure-eventgrid`)

Composable Terraform module wrapping [`../_shared`](../_shared/README.md) for the Azure Event Grid migration bridge. Provisions **Google Cloud Eventarc Advanced** (`google_eventarc_message_bus`, `google_eventarc_pipeline`, `google_eventarc_enrollment`) for Custom Topics and multi-tenant Event Domains (`egdomaintopic` CEL routing), **Cloud Pub/Sub** topics, pull subscriptions, and DLQs for Event Grid Namespaces, least-privilege IAM bindings, and Stage 1 / Stage 2 bridge wiring on canonical HTTP port **`:8086`** (overridable via `listen_port`) using container image `ghcr.io/mdhedley/cloud-migration-bridges/azure-eventgrid:v0.5.0` (default `auth_mode = "FEDERATED_PRINCIPAL"`, `schema_mode = "BILINGUAL_NATIVE"`).

See [`../_shared/README.md`](../_shared/README.md), the [modules index](../README.md), [`docs/architecture/03-terraform-and-deployment-topologies.md`](../../../docs/architecture/03-terraform-and-deployment-topologies.md), [`docs/architecture/06-identity-and-audit-architecture.md`](../../../docs/architecture/06-identity-and-audit-architecture.md), and the [Azure Event Grid bridge specification](../../../docs/specs/tier-1/06-azure-eventgrid.md).

## Requirements

| Name | Version |
|---|---|
| Terraform | `>= 1.9.0` |
| `hashicorp/google` | `>= 6.0.0, < 9.0.0` |

## Usage

```hcl
module "azure_eventgrid" {
  source = "github.com/mdhedley/cloud-migration-bridges//terraform/modules/azure-eventgrid?ref=v0.5.0"

  project_id          = "my-gcp-project"
  region              = "us-central1"
  name_prefix         = "bridge"
  deployment_topology = "sidecar_spec"
  auth_mode           = "FEDERATED_PRINCIPAL"
  workload_sa_email   = "app@my-gcp-project.iam.gserviceaccount.com"

  custom_topics = {
    orders-topic = {
      backend = "eventarc"
      push_subscriptions = {
        orders-hook = {
          endpoint_type      = "cloud_run"
          uri                = "https://orders-receiver.run.app/events"
          cel_filter         = "message.type == \"Acme.Orders.OrderCreated\""
          max_retry_attempts = 6
        }
      }
    }
  }

  event_domains = {
    orders-domain = {
      domain_topics = {
        tenant-alpha = {
          endpoint_type = "http"
          uri           = "https://alpha.example.com/webhook"
        }
      }
    }
  }

  namespaces = {
    orders-ns = {
      topics = {
        orders-events = {
          pull_subscriptions = {
            orders-pull-sub = {
              lock_duration_seconds = 60
              max_delivery_count    = 10
              enable_dlq            = true
            }
          }
        }
      }
    }
  }
}
```

### Deployment Topologies

- **`sidecar_spec`** *(default)*: Emits `cloud_run_sidecar_container`, `k8s_native_sidecar_spec`, `app_container_depends_on`, and `k8s_termination_grace_period_seconds` bound to loopback `127.0.0.1:8086` (or `127.0.0.1:<listen_port>`).
- **`cloud_run_internal`**: Deploys an internal-only Cloud Run v2 service (`INGRESS_TRAFFIC_INTERNAL_ONLY`) with Direct VPC Egress (`vpc_network_id` is required, and `auth_mode = "WORKLOAD_PASSTHROUGH"` is strictly rejected).
- **`resources_only`**: Retires Stage 1 proxy compute for Stage 2/3 native migration, outputting `stage2_sdk_config` and native `app_env_vars` without tearing down Eventarc buses/pipelines or Pub/Sub topics/subscriptions.

## Architecture & Resources Provisioned

- **Eventarc Advanced Custom Topics & Event Domains**:
  - `google_eventarc_message_bus.bus`: Provisioned for `custom_topics` with `backend = "eventarc"` (`${name_prefix}-eg-<topic>`) and `event_domains` (`${name_prefix}-eg-dom-<domain>`), with optional KMS encryption (`kms_key_name` falling back to `sts_session_kms_key_id`) and `log_severity = "INFO"` when `audit_profile = "compliance_strict"` (else `"NOTICE"`).
  - `google_eventarc_pipeline.push` & `google_eventarc_enrollment.push`: Provisioned per push subscription (`http`, `cloud_run`, `pubsub`, or `workflows` destination), using `cel_filter` for custom topics and `message.egdomaintopic == "<tenant>"` CEL routing for Event Domain tenants.
- **Cloud Pub/Sub Topics, Pull Subscriptions & DLQs**:
  - `google_pubsub_topic.custom`: Provisioned for `custom_topics` with `backend = "pubsub"` (`${name_prefix}-eg-<topic>`).
  - `google_pubsub_topic.ns_topic`, `google_pubsub_subscription.ns_sub`, and `google_pubsub_topic.ns_dlq`: Provisioned for `namespaces` Pull Delivery (`${name_prefix}-egns-*`, `${name_prefix}-egsub-*`, `${name_prefix}-egdlq-*`), clamping `ack_deadline_seconds` to `10..600` seconds and `max_delivery_attempts` to `5..100` deliveries.
- **Least-Privilege IAM Bindings**: When `workload_sa_email` is set, grants project-scoped `roles/eventarc.publisher` and `roles/eventarc.viewer` when Eventarc buses exist (as `google_eventarc_message_bus_iam_member` does not exist in `hashicorp/google`), plus resource-scoped `roles/pubsub.publisher` on custom/namespace/DLQ topics and `roles/pubsub.subscriber` + `roles/pubsub.viewer` on namespace pull subscriptions.
- **Application & Bridge Environment Wiring**: Exposes `AZURE_EVENTGRID_ENDPOINT`, `EVENTGRID_TOPIC_ENDPOINT`, and `AZURE_EVENTGRID_NAMESPACE_ENDPOINT` in `app_env_vars`, sets `MAX_EVENT_BYTES` in `bridge_env_vars`, and exports `eventarc_message_bus_ids`, `namespace_pubsub_subscriptions`, and `topic_endpoints`.
- **Shared Base Composition (`module.shared`)**: Delegates Cloud Run sidecar / internal service generation, immutable Cloud Logging audit buckets/sinks (`audit_config_services` defaults to `["eventarc.googleapis.com", "eventarcpublishing.googleapis.com", "pubsub.googleapis.com"]`), and `stage2_sdk_config` to [`../_shared`](../_shared/README.md) (`enable_pubsub_seek_role = false`).

## Inputs

| Name | Description | Type | Default | Required |
|---|---|---|---|---|
| `project_id` | Target GCP Project ID hosting Eventarc Message Buses, Enrollments, Pipelines, Pub/Sub topics/subscriptions, audit sinks, and optional internal Cloud Run services. | `string` | — | yes |
| `region` | Primary GCP region (for example, us-central1) for Eventarc Message Buses, Pipelines, and Cloud Run services. | `string` | — | yes |
| `name_prefix` | Naming prefix applied to managed resources for multi-environment isolation. | `string` | `"bridge"` | no |
| `deployment_topology` | Bridge deployment topology: sidecar_spec, cloud_run_internal, or resources_only. | `string` | `"sidecar_spec"` | no |
| `auth_mode` | 3-mode cryptographic caller identity: FEDERATED_PRINCIPAL, VERIFIED_HMAC_MAPPING, or WORKLOAD_PASSTHROUGH. | `string` | `"FEDERATED_PRINCIPAL"` | no |
| `workforce_identity_pool_id` | Optional GCP Workforce Identity Pool ID for FEDERATED_PRINCIPAL principalSubject attribution. | `string` | `null` | no |
| `oidc_jwks_uri` | Optional upstream Entra ID / OIDC HTTPS JWKS URI. | `string` | `null` | no |
| `oidc_issuer` | Optional expected HTTPS OIDC issuer (iss) URL. | `string` | `null` | no |
| `sts_session_kms_key_id` | Optional Cloud KMS CryptoKey resource ID used to encrypt Eventarc buses, pipelines, and Pub/Sub topics. | `string` | `null` | no |
| `audit_profile` | Cloud Audit Logs & Layer 4 bridge.audit.v1 profile: mutations_and_denials, compliance_strict, or minimal. | `string` | `"mutations_and_denials"` | no |
| `immutable_audit_retention_days` | Retention period in days (1-3650) for the Cloud Logging audit bucket. | `number` | `365` | no |
| `backend_profile` | Backing GCP messaging profile: eventarc-pubsub, eventarc-advanced, pubsub, eventarc-pubsub-ordered, or pubsub-hybrid. | `string` | `"eventarc-pubsub"` | no |
| `schema_mode` | Data representation mode: BILINGUAL_NATIVE or STRICT_ENVELOPE. | `string` | `"BILINGUAL_NATIVE"` | no |
| `auto_provision_dev` | Enables AUTO_PROVISION_DEV=true for non-production/emulator environments. | `bool` | `false` | no |
| `workload_sa_email` | Optional existing workload GCP Service Account email granted least-privilege IAM bindings. | `string` | `null` | no |
| `bridge_image_tag` | Pinned immutable OCI image tag or sha256 digest for the distroless azure-eventgrid container. | `string` | `"v0.5.0"` | no |
| `vpc_network_id` | VPC network resource ID required when deployment_topology is cloud_run_internal. | `string` | `null` | no |
| `labels` | User GCP resource labels applied to managed resources. | `map(string)` | `{}` | no |
| `custom_topics` | Map of Event Grid Custom Topics mapped onto Eventarc Message Buses (or Pub/Sub) with optional CEL-filtered push subscriptions. | `map(object({ backend = optional(string, "eventarc"), kms_key_name = optional(string, null), display_name = optional(string, null), push_subscriptions = optional(map(object({ endpoint_type = optional(string, "http"), uri = string, cel_filter = optional(string, "true"), max_retry_attempts = optional(number, 5) })), {}) }))` | `{}` | no |
| `event_domains` | Map of multi-tenant Event Domains mapped onto shared Eventarc Message Buses with egdomaintopic CEL enrollments. | `map(object({ kms_key_name = optional(string, null), display_name = optional(string, null), domain_topics = optional(map(object({ endpoint_type = optional(string, "http"), uri = string, max_retry_attempts = optional(number, 5) })), {}) }))` | `{}` | no |
| `namespaces` | Map of Event Grid Namespaces containing topics and Pull Delivery subscriptions backed by Cloud Pub/Sub. | `map(object({ topics = optional(map(object({ kms_key_name = optional(string, null), pull_subscriptions = optional(map(object({ lock_duration_seconds = optional(number, 60), max_delivery_count = optional(number, 10), filter = optional(string, null), enable_dlq = optional(bool, true) })), {}) })), {}) }))` | `{}` | no |
| `max_event_bytes` | Maximum Event Grid event/batch payload size in bytes enforced by the Stage 1 bridge (default 1048576 = 1 MiB). | `number` | `1048576` | no |
| `listen_port` | Optional override for bridge HTTP listen port (defaults to canonical port 8086 in _shared). | `number` | `null` | no |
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
| `app_env_vars` | Application runtime environment variables (AZURE_EVENTGRID_ENDPOINT, EVENTGRID_TOPIC_ENDPOINT, AZURE_EVENTGRID_NAMESPACE_ENDPOINT). |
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
| `eventarc_message_bus_ids` | Map of logical Event Grid topics/domains to provisioned Eventarc Message Bus or Pub/Sub Topic resource IDs. |
| `namespace_pubsub_subscriptions` | Map of Namespace subscription keys to provisioned Cloud Pub/Sub Subscription IDs. |
| `topic_endpoints` | Map of logical Event Grid custom topic/domain names to bridge endpoint URIs. |

## Testing

Run the hermetic mock-provider `terraform test` suite against an isolated temporary copy so `.terraform/` and `.terraform.lock.hcl` do not pollute the repository working tree:

```bash
terraform fmt -check -recursive -diff terraform/
TMP_TF="$(mktemp -d)" && trap 'rm -rf "$TMP_TF"' EXIT
cp -R terraform/modules "$TMP_TF/modules"
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/azure-eventgrid" init -backend=false -input=false -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/azure-eventgrid" validate -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/azure-eventgrid" test -no-color
```

# Azure Service Bus & Queue Storage Bridge (`terraform/modules/azure-servicebus-queues`)

Composable Terraform module wrapping [`../_shared`](../_shared/README.md) for the Azure Service Bus and Azure Queue Storage migration bridge. Provisions Cloud Pub/Sub topics, subscriptions, dead-letter queues (DLQs), CorrelationFilter compilation, an optional Cloud Tasks delayed-enqueue queue, least-privilege IAM bindings (including the custom Pub/Sub Seek role), and Stage 1 / Stage 2 bridge wiring on canonical HTTP/WebSocket/Queue REST port **`:8084`** and AMQP 1.0 TCP loopback port **`:5672`** using container image `ghcr.io/mdhedley/cloud-migration-bridges/azure-servicebus-queues:v0.5.0` (default `auth_mode = "FEDERATED_PRINCIPAL"`, `schema_mode = "BILINGUAL_NATIVE"`). Because `azure-servicebus-queues` is a streaming lease bridge, `sidecar_cpu_idle` defaults to `false` in `_shared` (`cpu_idle = false` on `cloud_run_sidecar_container`).

See [`../_shared/README.md`](../_shared/README.md), the [modules index](../README.md), [`docs/architecture/03-terraform-and-deployment-topologies.md`](../../../docs/architecture/03-terraform-and-deployment-topologies.md), [`docs/architecture/06-identity-and-audit-architecture.md`](../../../docs/architecture/06-identity-and-audit-architecture.md), and the [Azure Service Bus and Queue Storage bridge specification](../../../docs/specs/tier-1/04-azure-servicebus-queues.md).

## Requirements

| Name | Version |
|---|---|
| Terraform | `>= 1.9.0` |
| `hashicorp/google` | `>= 6.0.0, < 9.0.0` |

## Usage

```hcl
module "azure_servicebus_queues" {
  source = "github.com/mdhedley/cloud-migration-bridges//terraform/modules/azure-servicebus-queues?ref=v0.5.0"

  project_id                     = "my-gcp-project"
  region                         = "us-central1"
  name_prefix                    = "orders"
  deployment_topology            = "sidecar_spec"
  auth_mode                      = "FEDERATED_PRINCIPAL"
  workload_sa_email              = "app@my-gcp-project.iam.gserviceaccount.com"
  create_cloud_tasks_delay_queue = true

  servicebus_queues = [
    {
      name               = "orders"
      max_delivery_count = 10
      requires_session   = true
    }
  ]

  servicebus_topics = [
    {
      name = "events"
      subscriptions = [
        {
          name               = "rush"
          max_delivery_count = 12
          filter_type        = "correlation"
          correlation_filter = {
            subject = "order.created"
            properties = {
              region = "eastus"
            }
          }
        }
      ]
    }
  ]

  storage_queues = [
    {
      name         = "workitems"
      account_name = "devstoreaccount1"
    }
  ]
}
```

### Deployment Topologies

- **`sidecar_spec`** *(default)*: Emits `cloud_run_sidecar_container` (`cpu_idle = false`), `k8s_native_sidecar_spec` (exposing HTTP/WS `:8084` and `amqp` `:5672`), `app_container_depends_on`, and `k8s_termination_grace_period_seconds`, wiring `AMQP_TCP_ADDR=127.0.0.1:5672` for loopback AMQP 1.0 TCP clients.
- **`cloud_run_internal`**: Deploys an internal-only Cloud Run v2 service (`INGRESS_TRAFFIC_INTERNAL_ONLY`) with Direct VPC Egress (`vpc_network_id` is required, and `auth_mode = "WORKLOAD_PASSTHROUGH"` is strictly rejected).
- **`resources_only`**: Retires Stage 1 proxy compute for Stage 2/3 native migration, outputting `stage2_sdk_config` and native `app_env_vars` without tearing down Pub/Sub topics/subscriptions, Cloud Tasks queues, or audit sinks.

## Architecture & Resources Provisioned

- **Service Bus Queues (`sb-` Prefix)**: Provisions `google_pubsub_topic.sb_queue_topic` (`sb-<sanitized>`), `google_pubsub_subscription.sb_queue_sub` (`sb-<sanitized>-sub` with `ack_deadline_seconds` clamped `10..600` and `enable_message_ordering = requires_session`), and optional DLQ topic `google_pubsub_topic.sb_queue_dlq` (`sb-<sanitized>-dlq`). Native Pub/Sub `dead_letter_policy` is attached **only** when `enable_dlq = true` and `max_delivery_count` is in `5..100`; values outside `5..100` fall back to Stage 1 bridge DLQ handling.
- **Service Bus Topics & Subscriptions (`sb-` Prefix)**: Provisions `google_pubsub_topic.sb_topic` (`sb-<sanitized>`), `google_pubsub_subscription.sb_topic_sub` (`sb-<topic>-sub-<sub>`), and optional `google_pubsub_topic.sb_topic_sub_dlq` (`sb-<topic>-sub-<sub>-dlq`, following the same `5..100` native DLQ rule). Subscriptions with `filter_type = "correlation"` compile `content_type`, `correlation_id`, `subject`, `reply_to`, `session_id`, `to`, and `properties` clauses into native Pub/Sub filter syntax when the compiled expression is `<= 256` bytes; `sql` filters or `> 256`-byte correlation filters fall back to `filter = null` for Stage 1 bridge evaluation.
- **Azure Queue Storage (`azq-` Prefix)**: Provisions `google_pubsub_topic.az_storage_topic` (`azq-<account>-<queue>`) and `google_pubsub_subscription.az_storage_sub` (`azq-<account>-<queue>-sub`, `ack_deadline_seconds = 30`).
- **Optional Delayed Enqueue Queue (`google_cloud_tasks_queue.delayed_enqueue`)**: When `create_cloud_tasks_delay_queue = true`, provisions `<name_prefix>-servicebus-delayed` in `var.region` and sets `CLOUD_TASKS_QUEUE_PATH` in `bridge_env_vars`.
- **Least-Privilege IAM & Pub/Sub Seek Role**: When `workload_sa_email` is set, grants `roles/pubsub.publisher` on primary, DLQ, and storage topics; `roles/pubsub.subscriber` and `roles/pubsub.viewer` on all subscriptions; and `roles/cloudtasks.enqueuer` and `roles/cloudtasks.taskDeleter` on the Cloud Tasks queue. Composes `module.shared` with `enable_pubsub_seek_role = true` to provision the custom Pub/Sub Seek role (`pubsub_seek_role_name`).
- **Application & Bridge Environment Wiring**: Exposes `AZURE_SERVICEBUS_ENDPOINT`, `AZURE_SERVICEBUS_FULLY_QUALIFIED_NAMESPACE`, `AZURE_STORAGE_QUEUE_ENDPOINT`, `SERVICEBUS_CONNECTION_STRING`, and `AZURE_SERVICEBUS_CONNECTION_STRING` in `app_env_vars`, and sets `PUBSUB_PROJECT_ID`, optional `CLOUD_TASKS_QUEUE_PATH`, and `AMQP_TCP_ADDR` (in `sidecar_spec`) in `bridge_env_vars`.

## Inputs

| Name | Description | Type | Default | Required |
|---|---|---|---|---|
| `project_id` | Target GCP Project ID hosting Pub/Sub topics/subscriptions, optional Cloud Tasks queue, audit sinks, IAM bindings, and optional internal Cloud Run service. | `string` | — | yes |
| `region` | Primary GCP region (for example, us-central1) for Cloud Tasks delay queues, Cloud Run services, and backing resources. | `string` | — | yes |
| `name_prefix` | Naming prefix applied to managed resources for multi-environment isolation. | `string` | `"bridge"` | no |
| `deployment_topology` | Bridge deployment topology: sidecar_spec, cloud_run_internal, or resources_only. | `string` | `"sidecar_spec"` | no |
| `auth_mode` | 3-mode cryptographic caller identity: FEDERATED_PRINCIPAL, VERIFIED_HMAC_MAPPING, or WORKLOAD_PASSTHROUGH. | `string` | `"FEDERATED_PRINCIPAL"` | no |
| `workforce_identity_pool_id` | Optional GCP Workforce Identity Pool ID for FEDERATED_PRINCIPAL principalSubject attribution. | `string` | `null` | no |
| `oidc_jwks_uri` | Optional upstream IdP HTTPS OIDC JWKS URI. | `string` | `null` | no |
| `oidc_issuer` | Optional expected HTTPS OIDC issuer (iss) URL. | `string` | `null` | no |
| `sts_session_kms_key_id` | Optional Cloud KMS CryptoKey resource ID used to seal stateless session keys and Pub/Sub topics. | `string` | `null` | no |
| `audit_profile` | Cloud Audit Logs & Layer 4 bridge.audit.v1 profile: mutations_and_denials, compliance_strict, or minimal. | `string` | `"mutations_and_denials"` | no |
| `immutable_audit_retention_days` | Retention period in days (1-3650) for the Cloud Logging audit bucket. | `number` | `365` | no |
| `backend_profile` | Backing GCP messaging profile: pubsub or cloud-pubsub. | `string` | `"pubsub"` | no |
| `schema_mode` | Data representation mode: BILINGUAL_NATIVE or STRICT_ENVELOPE. | `string` | `"BILINGUAL_NATIVE"` | no |
| `auto_provision_dev` | Enables AUTO_PROVISION_DEV=true for non-production/emulator environments. | `bool` | `false` | no |
| `workload_sa_email` | Optional existing workload GCP Service Account email granted least-privilege IAM bindings. | `string` | `null` | no |
| `bridge_image_tag` | Pinned immutable OCI image tag or sha256 digest for the distroless azure-servicebus-queues container. | `string` | `"v0.5.0"` | no |
| `vpc_network_id` | VPC network resource ID required when deployment_topology is cloud_run_internal. | `string` | `null` | no |
| `labels` | User GCP resource labels applied to managed resources. | `map(string)` | `{}` | no |
| `servicebus_queues` | Optional list of Azure Service Bus queues to provision in Cloud Pub/Sub (supports sessions, lock duration, and native DLQ for max_delivery_count in 5..100). | `list(object({ name = string, lock_duration_seconds = optional(number, 60), message_ttl_seconds = optional(number, 1209600), max_delivery_count = optional(number, 10), requires_session = optional(bool, false), enable_dlq = optional(bool, true) }))` | `[]` | no |
| `servicebus_topics` | Optional list of Azure Service Bus topics and subscriptions (compiles CorrelationFilter <= 256B to native Pub/Sub filters; SQL or >256B filters fall back to null for Stage 1 evaluation). | `list(object({ name = string, message_ttl_seconds = optional(number, 1209600), subscriptions = optional(list(object({ name = string, lock_duration_seconds = optional(number, 60), max_delivery_count = optional(number, 10), requires_session = optional(bool, false), enable_dlq = optional(bool, true), filter_type = optional(string, "none"), correlation_filter = optional(object({ content_type = optional(string, null), correlation_id = optional(string, null), subject = optional(string, null), reply_to = optional(string, null), session_id = optional(string, null), to = optional(string, null), properties = optional(map(string), {}) }), null), sql_filter = optional(string, null) })), []) }))` | `[]` | no |
| `storage_queues` | Optional list of Azure Queue Storage queues to provision in Cloud Pub/Sub. | `list(object({ name = string, account_name = optional(string, "devstoreaccount1"), message_ttl_seconds = optional(number, 604800) }))` | `[]` | no |
| `create_cloud_tasks_delay_queue` | When true, provisions a Cloud Tasks queue used by Stage 1 ScheduledEnqueueTimeUtc delayed deliveries. | `bool` | `false` | no |
| `bridge_image_registry` | Container image registry prefix used for the distroless bridge image. | `string` | `"ghcr.io/mdhedley/cloud-migration-bridges"` | no |
| `pubsub_seek_role_id` | Optional explicit custom role ID override for the Pub/Sub Seek role. | `string` | `null` | no |
| `audit_log_raw_keys` | When true, sets AUDIT_LOG_RAW_KEYS=true. | `bool` | `false` | no |
| `audit_read_sample_rate` | Read sampling rate in [0.0, 1.0] wired to AUDIT_READ_SAMPLE_RATE. | `number` | `0` | no |

## Outputs

| Name | Description |
|---|---|
| `app_env_vars` | Application runtime environment variables for Service Bus and Queue Storage SDK endpoints. |
| `cloud_run_sidecar_container` | Cloud Run v2 multi-container sidecar definition exposing HTTP :8084 and AMQP 1.0 TCP :5672. |
| `k8s_native_sidecar_spec` | Hardened GKE 1.29+ native sidecar initContainer specification exposing HTTP :8084 and AMQP 1.0 TCP :5672. |
| `internal_service_uri` | Deterministic VPC-internal Cloud Run service URI when deployment_topology == cloud_run_internal. |
| `stage2_sdk_config` | Stage 2 SDK configuration object for zero-downtime migration. |
| `gcp_resource_ids` | Merged GCP resource IDs provisioned by this module and _shared. |
| `cloud_run_service_uri` | Live Cloud Run v2 service URI populated after apply. |
| `audit_log_bucket_id` | Provisioned Cloud Logging audit bucket ID. |
| `pubsub_seek_role_name` | Least-privilege custom Pub/Sub Seek role name provisioned by _shared. |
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
  terraform -chdir="$TMP_TF/modules/azure-servicebus-queues" init -backend=false -input=false -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/azure-servicebus-queues" validate -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/azure-servicebus-queues" test -no-color
```

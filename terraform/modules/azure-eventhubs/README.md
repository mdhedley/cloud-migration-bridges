# Azure Event Hubs Bridge (`terraform/modules/azure-eventhubs`)

Composable Terraform module wrapping [`../_shared`](../_shared/README.md) for the Azure Event Hubs migration bridge. Provisions Cloud Pub/Sub topics, ordered partition-filtered consumer-group subscriptions, optional Event Hubs Capture export subscriptions to Cloud Storage or BigQuery, least-privilege IAM bindings (including the custom Pub/Sub Seek role), and Stage 1 / Stage 2 bridge wiring on canonical HTTP/WebSocket port **`:8088`** (overridable via `listen_port`) and AMQP 1.0 TCP loopback port **`:5673`** using container image `ghcr.io/mdhedley/cloud-migration-bridges/azure-eventhubs:v0.5.0` (default `auth_mode = "FEDERATED_PRINCIPAL"`, `schema_mode = "BILINGUAL_NATIVE"`). Because `azure-eventhubs` is a streaming lease bridge, `sidecar_cpu_idle` defaults to `false` in `_shared` (`cpu_idle = false` on `cloud_run_sidecar_container`).

See [`../_shared/README.md`](../_shared/README.md), the [modules index](../README.md), [`docs/architecture/03-terraform-and-deployment-topologies.md`](../../../docs/architecture/03-terraform-and-deployment-topologies.md), [`docs/architecture/06-identity-and-audit-architecture.md`](../../../docs/architecture/06-identity-and-audit-architecture.md), and the [Azure Event Hubs bridge specification](../../../docs/specs/tier-1/08-azure-eventhubs.md).

## Requirements

| Name | Version |
|---|---|
| Terraform | `>= 1.9.0` |
| `hashicorp/google` | `>= 6.0.0, < 9.0.0` |

## Usage

```hcl
module "azure_eventhubs" {
  source = "github.com/mdhedley/cloud-migration-bridges//terraform/modules/azure-eventhubs?ref=v0.5.0"

  project_id          = "my-gcp-project"
  region              = "us-central1"
  name_prefix         = "telemetry"
  deployment_topology = "sidecar_spec"
  auth_mode           = "FEDERATED_PRINCIPAL"
  workload_sa_email   = "eh-app@my-gcp-project.iam.gserviceaccount.com"

  event_hubs = [
    {
      name            = "telemetry.ingest"
      partition_count = 4
      retention_hours = 48
      consumer_groups = ["$Default", "analytics"]
    }
  ]

  enable_capture_gcs = true
  capture_gcs_bucket = "eh-capture-archive"
}
```

### Deployment Topologies

- **`sidecar_spec`** *(default)*: Emits `cloud_run_sidecar_container` (`cpu_idle = false`), `k8s_native_sidecar_spec` (exposing HTTP/WS `:8088` and `amqp` `:5673`), `app_container_depends_on`, and `k8s_termination_grace_period_seconds`, wiring `AMQP_TCP_ADDR=127.0.0.1:5673` for loopback AMQP 1.0 TCP clients.
- **`cloud_run_internal`**: Deploys an internal-only Cloud Run v2 service (`INGRESS_TRAFFIC_INTERNAL_ONLY`) with Direct VPC Egress (`vpc_network_id` is required, `vpc_subnetwork_id` optional, and `auth_mode = "WORKLOAD_PASSTHROUGH"` is strictly rejected).
- **`resources_only`**: Retires Stage 1 proxy compute for Stage 2/3 native migration, outputting `stage2_sdk_config` and native `app_env_vars` without tearing down Pub/Sub topics, partition subscriptions, Capture subscriptions, or audit sinks.

## Architecture & Resources Provisioned

- **Event Hub Pub/Sub Topics (`google_pubsub_topic.hub`)**: Provisions `eh-<sanitized_hub>` per entry in `var.event_hubs` with `message_retention_duration` set to `<retention_hours * 3600>s` and optional CMEK (`sts_session_kms_key_id`).
- **Partition-Filtered Consumer Group Subscriptions (`google_pubsub_subscription.partition`)**: Provisions `eh-<hub>-cg-<cg>-p<id>` for every `(hub, consumer_group, partition)` tuple (`$Default` normalizes to `default`, `$Custom` to `custom`) with `filter = "attributes._eh_part = \"<id>\""`, `enable_message_ordering = true`, `retain_acked_messages = true`, `message_retention_duration`, and `ack_deadline_seconds`.
- **Optional Event Hubs Capture Export Subscriptions**: When `enable_capture_gcs = true`, provisions `<topic>-capture-gcs` (`google_pubsub_subscription.capture_gcs`) exporting to `capture_gcs_bucket` under `<sanitized_name>/`; when `enable_capture_bigquery = true`, provisions `<topic>-capture-bq` (`google_pubsub_subscription.capture_bigquery`) exporting to `capture_bigquery_table` with `write_metadata = true`.
- **Least-Privilege IAM & Pub/Sub Seek Role**: When `workload_sa_email` is set, grants `roles/pubsub.publisher` on hub topics (`google_pubsub_topic_iam_member.hub_publisher`) and `roles/pubsub.subscriber` on partition subscriptions (`google_pubsub_subscription_iam_member.partition_subscriber`). Composes `module.shared` with `enable_pubsub_seek_role = true` to provision the custom Pub/Sub Seek role (`pubsub_seek_role_name`) and subscription bindings for offset/timestamp checkpoints.
- **Application & Bridge Environment Wiring**: Exposes `AZURE_EVENTHUBS_ENDPOINT` and `EVENTHUB_FULLY_QUALIFIED_NAMESPACE` in `app_env_vars`, configures `DEFAULT_PARTITION_COUNT`, `MAX_MESSAGE_BYTES`, `EVENT_HUBS_JSON`, and `AMQP_TCP_ADDR` (in `sidecar_spec`) in `bridge_env_vars`, and exports `eventhub_topic_ids` and `partition_subscription_ids`.

## Inputs

| Name | Description | Type | Default | Required |
|---|---|---|---|---|
| `project_id` | Target GCP Project ID hosting Pub/Sub Event Hub topics, partition subscriptions, audit sinks, IAM bindings, and optional internal Cloud Run services. | `string` | — | yes |
| `region` | Primary GCP region (for example, us-central1) for regional Cloud Run services and backing resources. | `string` | — | yes |
| `name_prefix` | Naming prefix applied to managed resources for multi-environment isolation. | `string` | `"bridge"` | no |
| `deployment_topology` | Bridge deployment topology: sidecar_spec, cloud_run_internal, or resources_only. | `string` | `"sidecar_spec"` | no |
| `auth_mode` | 3-mode cryptographic caller identity: FEDERATED_PRINCIPAL, VERIFIED_HMAC_MAPPING, or WORKLOAD_PASSTHROUGH. | `string` | `"FEDERATED_PRINCIPAL"` | no |
| `workforce_identity_pool_id` | Optional GCP Workforce Identity Pool ID for FEDERATED_PRINCIPAL principalSubject attribution. | `string` | `null` | no |
| `oidc_jwks_uri` | Optional upstream IdP HTTPS OIDC JWKS URI. | `string` | `null` | no |
| `oidc_issuer` | Optional expected HTTPS OIDC issuer (iss) URL. | `string` | `null` | no |
| `sts_session_kms_key_id` | Optional Cloud KMS CryptoKey resource ID used to seal stateless session keys and CMEK-encrypt Pub/Sub topics. | `string` | `null` | no |
| `audit_profile` | Cloud Audit Logs & Layer 4 bridge.audit.v1 profile: mutations_and_denials, compliance_strict, or minimal. | `string` | `"mutations_and_denials"` | no |
| `immutable_audit_retention_days` | Retention period in days (1-3650) for the Cloud Logging audit bucket. | `number` | `365` | no |
| `backend_profile` | Backing GCP messaging profile: pubsub or cloud-pubsub. | `string` | `"pubsub"` | no |
| `schema_mode` | Data representation mode: BILINGUAL_NATIVE or STRICT_ENVELOPE. | `string` | `"BILINGUAL_NATIVE"` | no |
| `auto_provision_dev` | Enables AUTO_PROVISION_DEV=true for non-production/emulator environments. | `bool` | `false` | no |
| `workload_sa_email` | Optional existing workload GCP Service Account email granted least-privilege IAM bindings. | `string` | `null` | no |
| `bridge_image_tag` | Pinned immutable OCI image tag or sha256 digest for the distroless azure-eventhubs container. | `string` | `"v0.5.0"` | no |
| `vpc_network_id` | VPC network resource ID required when deployment_topology is cloud_run_internal. | `string` | `null` | no |
| `labels` | User GCP resource labels applied to managed resources. | `map(string)` | `{}` | no |
| `event_hubs` | List of Azure Event Hubs to provision in Cloud Pub/Sub with ordered, retained, partition-filtered consumer-group subscriptions. | `list(object({ name = string, partition_count = optional(number, 4), retention_hours = optional(number, 24), consumer_groups = optional(list(string), ["$Default"]), ack_deadline_seconds = optional(number, 60) }))` | `[]` | no |
| `default_partition_count` | Default virtual partition count wired to DEFAULT_PARTITION_COUNT for Stage 1 auto-provisioned Event Hubs. | `number` | `4` | no |
| `max_batch_bytes` | Maximum batch/message payload size in bytes wired to MAX_MESSAGE_BYTES (up to 1 MiB Event Hubs Standard/Premium cap). | `number` | `1048576` | no |
| `enable_capture_gcs` | When true, provisions a Pub/Sub Cloud Storage export subscription per Event Hub targeting capture_gcs_bucket. | `bool` | `false` | no |
| `capture_gcs_bucket` | Target GCS bucket name for Event Hubs Capture export subscriptions when enable_capture_gcs is true. | `string` | `null` | no |
| `enable_capture_bigquery` | When true, provisions a Pub/Sub BigQuery export subscription per Event Hub targeting capture_bigquery_table. | `bool` | `false` | no |
| `capture_bigquery_table` | Target BigQuery table (<project>:<dataset>.<table>) for Event Hubs Capture export subscriptions when enable_capture_bigquery is true. | `string` | `null` | no |
| `bridge_image_registry` | Container image registry prefix used for the distroless bridge image. | `string` | `"ghcr.io/mdhedley/cloud-migration-bridges"` | no |
| `pubsub_seek_role_id` | Optional explicit custom IAM role ID override for Pub/Sub Seek (delegated to _shared). | `string` | `null` | no |
| `enable_pubsub_seek_subscription_iam` | Controls subscription-level custom Pub/Sub Seek IAM bindings in _shared. | `bool` | `null` | no |
| `listen_port` | Optional override for bridge HTTP/WS listen port (defaults to canonical port 8088 in _shared). | `number` | `null` | no |
| `enable_immutable_audit_sink` | When true and audit_profile != minimal, provisions immutable Cloud Logging audit bucket and sink. | `bool` | `true` | no |
| `allow_destructive_dev` | Enables ALLOW_DESTRUCTIVE_DEV=true for ephemeral dev/emulator teardown. | `bool` | `false` | no |
| `audit_log_raw_keys` | When true, emits raw keys instead of salted SHA-256 keyHash in audit logs. | `bool` | `false` | no |
| `audit_read_sample_rate` | Sampling rate in [0.0, 1.0] for Layer 4 audit read logs. | `number` | `0` | no |
| `audit_config_services` | Optional override list of GCP API service names for Data Access Audit Logs. | `list(string)` | `[]` | no |
| `oidc_audiences` | Optional list of accepted OIDC aud claim values. | `list(string)` | `[]` | no |
| `direct_path_enabled` | When true, enables gRPC DirectPath-xDS transport. | `bool` | `false` | no |
| `workload_identity_pool_id` | Optional GCP Workload Identity Pool ID wired to WORKLOAD_IDENTITY_POOL_ID. | `string` | `null` | no |
| `vpc_subnetwork_id` | Optional VPC subnetwork resource ID paired with vpc_network_id for Cloud Run Direct VPC Egress. | `string` | `null` | no |
| `enable_http2` | When true, sets the Cloud Run container port name to h2c instead of http1. | `bool` | `false` | no |

## Outputs

| Name | Description |
|---|---|
| `app_env_vars` | Application runtime environment variables for Azure Event Hubs (AZURE_EVENTHUBS_ENDPOINT, EVENTHUB_FULLY_QUALIFIED_NAMESPACE, or Stage 2 native config). |
| `cloud_run_sidecar_container` | Cloud Run v2 multi-container sidecar definition exposing HTTP/WS :8088 with cpu_idle = false. |
| `k8s_native_sidecar_spec` | Hardened GKE 1.29+ native sidecar initContainer specification exposing HTTP/WS :8088 and AMQP 1.0 TCP :5673. |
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
| `eventhub_topic_ids` | Map of Azure Event Hub names to backing Cloud Pub/Sub topic IDs. |
| `partition_subscription_ids` | Map of hub:consumer_group:partition keys to ordered, retained, partition-filtered Pub/Sub subscription IDs. |

## Testing

Run the hermetic mock-provider `terraform test` suite against an isolated temporary copy so `.terraform/` and `.terraform.lock.hcl` do not pollute the repository working tree:

```bash
terraform fmt -check -recursive -diff terraform/
TMP_TF="$(mktemp -d)" && trap 'rm -rf "$TMP_TF"' EXIT
cp -R terraform/modules "$TMP_TF/modules"
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/azure-eventhubs" init -backend=false -input=false -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/azure-eventhubs" validate -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/azure-eventhubs" test -no-color
```

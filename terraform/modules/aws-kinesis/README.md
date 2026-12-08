# AWS Kinesis Bridge Terraform Module (`terraform/modules/aws-kinesis`)

Provisions **Cloud Pub/Sub** stream topics, ordered shard-filtered replayable subscriptions, least-privilege Pub/Sub Seek and Cloud Monitoring IAM bindings, and Stage 1/2/3 wiring for the `aws-kinesis` migration bridge (`ghcr.io/mdhedley/cloud-migration-bridges/aws-kinesis:v0.5.1`, default port `:8087` with `h2c` HTTP/2 EventStream multiplexing for `SubscribeToShard` and `cpu_idle = false`). Emits `AWS_ENDPOINT_URL_KINESIS`, `AWS_ENDPOINT_URL_CLOUDWATCH`, and `AWS_ENDPOINT_URL_STS` in `app_env_vars`.

See [`../_shared/README.md`](../_shared/README.md) for base module invariants, [`../../../docs/specs/tier-1/07-aws-kinesis.md`](../../../docs/specs/tier-1/07-aws-kinesis.md) for the service specification, [`../../../docs/architecture/03-terraform-and-deployment-topologies.md`](../../../docs/architecture/03-terraform-and-deployment-topologies.md) and [`../../../docs/architecture/06-identity-and-audit-architecture.md`](../../../docs/architecture/06-identity-and-audit-architecture.md) for deployment and security architecture, or return to the [modules index](../README.md).

## Requirements

| Name | Version |
|---|---|
| `terraform` | `>= 1.9.0` |
| `google` (`hashicorp/google`) | `>= 6.0.0, < 9.0.0` |

## Usage

```hcl
module "kinesis_bridge" {
  source = "github.com/mdhedley/cloud-migration-bridges//terraform/modules/aws-kinesis?ref=v0.5.1"

  project_id                   = "my-gcp-project"
  region                       = "us-central1"
  name_prefix                  = "telemetry"
  deployment_topology          = "sidecar_spec"
  auth_mode                    = "FEDERATED_PRINCIPAL"
  workload_sa_email            = "kinesis-app@my-gcp-project.iam.gserviceaccount.com"
  enable_cloud_monitoring_sink = true

  streams = [
    {
      name                = "orders.events"
      virtual_shard_count = 4
      retention_hours     = 48
      efo_consumers       = ["default", "analytics"]
    }
  ]
}
```

> **Note:** Only `project_id` and `region` are required. For local monorepo composition, set `source = "./terraform/modules/aws-kinesis"`. Because `aws-kinesis` is a streaming lease bridge, `../_shared` sets `cpu_idle = false` by default and exposes `h2c` on port `8087` when `enable_http2 = true`. When `deployment_topology = "cloud_run_internal"`, `vpc_network_id` is required and `auth_mode = "WORKLOAD_PASSTHROUGH"` is rejected.

## Architecture & Resources Provisioned

- **Stream Topics & Shard Subscriptions**:
  - `google_pubsub_topic.stream`: One Cloud Pub/Sub topic (`kin-<sanitized-stream-name>`) per entry in `var.streams`, with optional CMEK via `sts_session_kms_key_id`.
  - `google_pubsub_subscription.shard`: One ordered, replayable Pub/Sub subscription (`kin-<stream>-<consumer>-shard-<000000000000..>`) per `(stream, consumer, virtual_shard)` combination (`enable_message_ordering = true`, `retain_acked_messages = true`, `ack_deadline_seconds = 60`, `message_retention_duration` derived from `retention_hours`, and `filter = attributes._kin_shard = "shardId-..."`).
- **Least-Privilege IAM (when `workload_sa_email` is set)**:
  - `google_pubsub_topic_iam_member.stream_publisher`: Grants `roles/pubsub.publisher` on each stream topic.
  - `google_pubsub_subscription_iam_member.shard_subscriber`: Grants `roles/pubsub.subscriber` on each shard subscription.
  - `google_project_iam_member.cloud_monitoring_metric_writer`: Grants `roles/monitoring.metricWriter` when `enable_cloud_monitoring_sink = true`.
- **Shared Foundation (`module.shared` -> `../_shared`)**: Sets `enable_pubsub_seek_role = true` to create a custom least-privilege Pub/Sub Seek IAM role bound to all shard subscriptions, configures `h2c` transport (`enable_http2 = true`) and `cpu_idle = false`, and conditionally provisions the internal Cloud Run service (`cloud_run_internal`), Layer 4 audit sinks, Data Access audit configs (`pubsub.googleapis.com` and optional `monitoring.googleapis.com`), and STS Cloud KMS IAM.

## Inputs

| Name | Description | Type | Default | Required |
|---|---|---|---|---|
| `project_id` | Target GCP Project ID hosting Pub/Sub stream topics, shard subscriptions, audit sinks, IAM bindings, and optional internal Cloud Run services. | `string` | `n/a` | yes |
| `region` | Primary GCP region (for example, us-central1) for regional Cloud Run services and backing resources. | `string` | `n/a` | yes |
| `name_prefix` | Naming prefix applied to managed resources for multi-environment isolation. | `string` | `"bridge"` | no |
| `deployment_topology` | Bridge deployment topology: sidecar_spec, cloud_run_internal, or resources_only. | `string` | `"sidecar_spec"` | no |
| `auth_mode` | 3-mode cryptographic caller identity: FEDERATED_PRINCIPAL, VERIFIED_HMAC_MAPPING, or WORKLOAD_PASSTHROUGH. | `string` | `"FEDERATED_PRINCIPAL"` | no |
| `workforce_identity_pool_id` | Optional GCP Workforce Identity Pool ID for FEDERATED_PRINCIPAL principalSubject attribution. | `string` | `null` | no |
| `oidc_jwks_uri` | Optional upstream IdP HTTPS OIDC JWKS URI. | `string` | `null` | no |
| `oidc_issuer` | Optional expected HTTPS OIDC issuer (iss) URL. | `string` | `null` | no |
| `sts_session_kms_key_id` | Optional Cloud KMS CryptoKey resource ID used to seal stateless session keys and CMEK-encrypt Pub/Sub stream topics. | `string` | `null` | no |
| `audit_profile` | Cloud Audit Logs & Layer 4 bridge.audit.v1 profile: mutations_and_denials, compliance_strict, or minimal. | `string` | `"mutations_and_denials"` | no |
| `immutable_audit_retention_days` | Retention period in days (1-3650) for the Cloud Logging audit bucket. | `number` | `365` | no |
| `backend_profile` | Backing GCP profile for Kinesis streams (pubsub or memory). | `string` | `"pubsub"` | no |
| `schema_mode` | Payload mode: BILINGUAL_NATIVE (unpacks KPL batches and emits native Pub/Sub records) or STRICT_ENVELOPE (preserves raw/KPL wire payloads intact). | `string` | `"BILINGUAL_NATIVE"` | no |
| `auto_provision_dev` | Enables AUTO_PROVISION_DEV=true for non-production/emulator environments. Must remain false in production where Terraform owns stream DDL. | `bool` | `false` | no |
| `workload_sa_email` | Optional existing workload GCP Service Account email granted least-privilege Pub/Sub publisher, subscriber, seek, and Cloud Monitoring metricWriter IAM bindings. | `string` | `null` | no |
| `bridge_image_tag` | Pinned immutable OCI image tag, sha256 digest, or tag@sha256 digest for the distroless aws-kinesis bridge container. | `string` | `"v0.5.1"` | no |
| `vpc_network_id` | VPC network resource ID required when deployment_topology == cloud_run_internal. | `string` | `null` | no |
| `labels` | User GCP resource labels applied to all managed resources. | `map(string)` | `{}` | no |
| `streams` | Declarative AWS Kinesis Data Streams mapped to Cloud Pub/Sub topics (`kin-<stream>`) and ordered shard-filtered replayable subscriptions (`kin-<stream>-<consumer>-shard-<k>`). | `list(object({ name = string, virtual_shard_count = optional(number, 4), retention_hours = optional(number, 24), efo_consumers = optional(list(string), ["default"]) }))` | `[]` | no |
| `virtual_shard_count` | Default virtual shard count across the 128-bit MD5 hash ring (1..1024, default 4). | `number` | `4` | no |
| `max_record_bytes` | Maximum record payload size in bytes (1024..10485760, default 1048576 = 1 MiB). | `number` | `1048576` | no |
| `kpl_deaggregate` | When true and schema_mode == BILINGUAL_NATIVE, unpacks KPL 0xF3899AC2 aggregated records with MD5 + protobuf verification. | `bool` | `true` | no |
| `enable_cloud_monitoring_sink` | When true and workload_sa_email is set, grants roles/monitoring.metricWriter for built-in CloudWatch PutMetricData forwarding. | `bool` | `false` | no |
| `pubsub_seek_role_id` | Optional explicit custom IAM role ID override for Pub/Sub Seek (delegated to _shared). | `string` | `null` | no |
| `enable_pubsub_seek_subscription_iam` | Controls subscription-level custom Pub/Sub Seek IAM bindings in _shared. | `bool` | `null` | no |
| `listen_port` | Optional override for bridge HTTP/h2c listen port (defaults to canonical port 8087 in _shared). | `number` | `null` | no |
| `enable_immutable_audit_sink` | When true and audit_profile != minimal, provisions immutable Cloud Logging audit bucket and sink. | `bool` | `true` | no |
| `allow_destructive_dev` | Enables ALLOW_DESTRUCTIVE_DEV=true for ephemeral dev/emulator teardown. | `bool` | `false` | no |
| `audit_log_raw_keys` | When true, emits raw keys instead of salted SHA-256 keyHash in audit logs. | `bool` | `false` | no |
| `audit_read_sample_rate` | Sampling rate in [0.0, 1.0] for Layer 4 audit read logs. | `number` | `0` | no |
| `audit_config_services` | Optional override list of GCP API service names for Data Access Audit Logs. | `list(string)` | `[]` | no |
| `oidc_audiences` | Optional list of accepted OIDC aud claim values. | `list(string)` | `[]` | no |
| `direct_path_enabled` | When true, enables gRPC DirectPath-xDS transport. | `bool` | `false` | no |
| `workload_identity_pool_id` | Optional GCP Workload Identity Pool ID wired to WORKLOAD_IDENTITY_POOL_ID. | `string` | `null` | no |
| `vpc_subnetwork_id` | Optional VPC subnetwork resource ID paired with vpc_network_id for Cloud Run Direct VPC Egress. | `string` | `null` | no |
| `enable_http2` | When true, exposes the bridge port with h2c (required for SubscribeToShard HTTP/2 EventStream multiplexing). | `bool` | `true` | no |

## Outputs

| Name | Description |
|---|---|
| `app_env_vars` | Application runtime environment variables (AWS_ENDPOINT_URL_KINESIS, AWS_ENDPOINT_URL_CLOUDWATCH, AWS_ENDPOINT_URL_STS, or Stage 2 native config). |
| `cloud_run_sidecar_container` | Cloud Run v2 multi-container sidecar definition (with h2c port 8087 and cpu_idle = false). |
| `k8s_native_sidecar_spec` | Hardened GKE 1.29+ native sidecar initContainer specification. |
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
| `stream_topic_ids` | Map of AWS Kinesis stream names to backing Cloud Pub/Sub topic IDs. |
| `shard_subscription_ids` | Map of stream:consumer:shard keys to ordered, shard-filtered Pub/Sub subscription IDs. |

## Testing

The module test suite (`tests/module.tftest.hcl`) uses Terraform's mock provider and runs with `$0` GCP spend and zero cloud credentials:

```bash
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir=terraform/modules/aws-kinesis init -backend=false -input=false -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir=terraform/modules/aws-kinesis validate -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir=terraform/modules/aws-kinesis test -no-color
```

If running directly inside a repository checkout, remove `terraform/modules/aws-kinesis/.terraform/` and `terraform/modules/aws-kinesis/.terraform.lock.hcl` afterward (or run `make test-unit`, which executes in an isolated temporary copy).

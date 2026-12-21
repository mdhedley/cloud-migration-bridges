# AWS SQS & SNS Bridge Terraform Module (`terraform/modules/aws-sqs-sns`)

Provisions **Cloud Pub/Sub** topics and subscriptions, optional **Cloud Tasks** delay queues (`SQS DelaySeconds > 0`), optional **Cloud Firestore** 5-minute FIFO deduplication IAM, least-privilege IAM bindings, custom Pub/Sub Seek IAM roles, and Stage 1/2/3 wiring for the `aws-sqs-sns` migration bridge (`ghcr.io/mdhedley/cloud-migration-bridges/aws-sqs-sns:v0.5.1`, default HTTP port `:8083`, `cpu_idle = false`). Emits `AWS_ENDPOINT_URL_SQS`, `AWS_ENDPOINT_URL_SNS`, and `AWS_ENDPOINT_URL_STS` in `app_env_vars`.

See [`../_shared/README.md`](../_shared/README.md) for base module invariants, [`../../../docs/specs/tier-1/03-aws-sqs-sns.md`](../../../docs/specs/tier-1/03-aws-sqs-sns.md) for the service specification, [`../../../docs/architecture/03-terraform-and-deployment-topologies.md`](../../../docs/architecture/03-terraform-and-deployment-topologies.md) and [`../../../docs/architecture/06-identity-and-audit-architecture.md`](../../../docs/architecture/06-identity-and-audit-architecture.md) for deployment and security architecture, or return to the [modules index](../README.md).

## Requirements

| Name | Version |
|---|---|
| `terraform` | `>= 1.9.0` |
| `google` (`hashicorp/google`) | `>= 6.0.0, < 9.0.0` |

## Usage

```hcl
module "sqs_sns_bridge" {
  source = "github.com/mdhedley/cloud-migration-bridges//terraform/modules/aws-sqs-sns?ref=v0.5.1"

  project_id              = "my-gcp-project"
  region                  = "us-central1"
  name_prefix             = "orders"
  deployment_topology     = "sidecar_spec"
  auth_mode               = "FEDERATED_PRINCIPAL"
  workload_sa_email       = "app-workload@my-gcp-project.iam.gserviceaccount.com"
  enable_delayed_delivery = true
  enable_firestore_state  = true

  queues = [
    {
      name                       = "orders"
      visibility_timeout_seconds = 30
    },
    {
      name               = "orders.fifo"
      dead_letter_target = "orders-dlq.fifo"
      max_receive_count  = 5
    },
    {
      name = "orders-dlq.fifo"
    }
  ]

  sns_topics = [
    {
      name = "order-events"
      subscriptions = [
        {
          id       = "orders"
          endpoint = "orders"
        }
      ]
    }
  ]
}
```

> **Note:** Only `project_id` and `region` are required. For local monorepo composition, set `source = "./terraform/modules/aws-sqs-sns"`. Because `aws-sqs-sns` is a streaming lease bridge, `../_shared` sets `cpu_idle = false` by default on `cloud_run_sidecar_container`. When `deployment_topology = "cloud_run_internal"`, `vpc_network_id` is required and `auth_mode = "WORKLOAD_PASSTHROUGH"` is rejected.

## Architecture & Resources Provisioned

- **SQS Queues on Cloud Pub/Sub (`google_pubsub_topic.sqs_queue`, `google_pubsub_subscription.sqs_queue`)**:
  - Creates one Pub/Sub topic and subscription (`sqs-<name>`) per queue in `var.queues`, enabling `enable_message_ordering = true` for `.fifo` queues, clamping `ack_deadline_seconds` to `10..600`, and applying optional CMEK via `sts_session_kms_key_id`.
  - Attaches a native Pub/Sub `dead_letter_policy` when `dead_letter_target != null` and `5 <= max_receive_count <= 100` (Pub/Sub minimum/maximum bounds); smaller thresholds are handled by the bridge runtime.
- **SNS Topics & Subscriptions (`google_pubsub_topic.sns_topic`, `google_pubsub_subscription.sns_sub`)**:
  - Creates one Pub/Sub topic (`sns-<topic>`) per `sns_topics` entry and one subscription (`sns-<topic>-<sub_id>`) per subscription, compiling SNS `filter_policy` JSON into Pub/Sub filter syntax (up to 256 characters).
- **Optional Delay & FIFO State Backends**:
  - `google_cloud_tasks_queue.sqs_delay`: Provisioned (`<name_prefix>-sqs-delay`) when `enable_delayed_delivery = true` to back `DelaySeconds > 0` (`DELAY_BACKEND = "CLOUD_TASKS"`).
  - Firestore FIFO deduplication (`FIFO_DEDUP_STORE = "FIRESTORE"`): Enabled when `enable_firestore_state = true`, targeting `var.firestore_database_id`.
- **Least-Privilege IAM (when `workload_sa_email` is set)**:
  - `roles/pubsub.publisher` on SQS and SNS topics (`google_pubsub_topic_iam_member.sqs_publisher`, `sns_publisher`) and `roles/pubsub.subscriber` on SQS subscriptions (`google_pubsub_subscription_iam_member.sqs_subscriber`).
  - `roles/cloudtasks.enqueuer` on the delay queue when `enable_delayed_delivery = true`.
  - `roles/datastore.user` scoped by an IAM CEL condition to `projects/${var.project_id}/databases/${var.firestore_database_id}` when `enable_firestore_state = true`.
- **Shared Foundation (`module.shared` -> `../_shared`)**: Sets `enable_pubsub_seek_role = true` to provision a custom least-privilege Pub/Sub Seek IAM role bound to SQS subscriptions, sets `cpu_idle = false`, and conditionally provisions the internal Cloud Run service (`cloud_run_internal`), Layer 4 audit sinks, Data Access audit configs (`pubsub.googleapis.com`, plus optional `cloudtasks.googleapis.com` and `firestore.googleapis.com`), and STS Cloud KMS IAM.

## Inputs

| Name | Description | Type | Default | Required |
|---|---|---|---|---|
| `project_id` | Target GCP Project ID hosting Pub/Sub topics/subscriptions, Cloud Tasks queues, audit sinks, IAM bindings, and optional internal Cloud Run services. | `string` | `n/a` | yes |
| `region` | Primary GCP region (for example, us-central1) for Cloud Tasks delay queues, Cloud Run services, and backing resources. | `string` | `n/a` | yes |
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
| `bridge_image_tag` | Pinned immutable OCI image tag or sha256 digest for the distroless aws-sqs-sns container. | `string` | `"v0.5.1"` | no |
| `vpc_network_id` | VPC network resource ID required when deployment_topology is cloud_run_internal. | `string` | `null` | no |
| `labels` | User GCP resource labels applied to managed resources. | `map(string)` | `{}` | no |
| `queues` | Optional list of AWS SQS queues to provision in Cloud Pub/Sub (supports .fifo ordering, visibility timeout, retention, and native Pub/Sub DLQ for max_receive_count >= 5). | `list(object({ name = string, visibility_timeout_seconds = optional(number, 30), message_retention_seconds = optional(number, 345600), receive_wait_time_seconds = optional(number, 0), content_based_dedup = optional(bool, false), dead_letter_target = optional(string, null), max_receive_count = optional(number, 5) }))` | `[]` | no |
| `sns_topics` | Optional list of AWS SNS topics and subscriptions to provision in Cloud Pub/Sub. | `list(object({ name = string, subscriptions = optional(list(object({ id = string, protocol = optional(string, "sqs"), endpoint = string, filter_policy = optional(string, null), raw_delivery = optional(bool, false) })), []) }))` | `[]` | no |
| `enable_delayed_delivery` | When true, provisions a Cloud Tasks queue for SQS DelaySeconds > 0 delivery scheduling and grants roles/cloudtasks.enqueuer. | `bool` | `false` | no |
| `enable_firestore_state` | When true, configures Firestore-backed 5-minute FIFO deduplication state and grants roles/datastore.user. | `bool` | `false` | no |
| `firestore_database_id` | Target Cloud Firestore database ID for FIFO deduplication state when enable_firestore_state is true. | `string` | `"(default)"` | no |
| `pubsub_seek_role_id` | Optional explicit custom IAM role ID override for Pub/Sub Seek (delegated to _shared). | `string` | `null` | no |
| `enable_pubsub_seek_subscription_iam` | Controls subscription-level custom Pub/Sub Seek IAM bindings in _shared. | `bool` | `null` | no |
| `listen_port` | Optional override for bridge HTTP listen port (defaults to canonical port 8083 in _shared). | `number` | `null` | no |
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
| `app_env_vars` | Application runtime environment variables (AWS_ENDPOINT_URL_SQS, AWS_ENDPOINT_URL_SNS, AWS_ENDPOINT_URL_STS, or Stage 2 native config). |
| `cloud_run_sidecar_container` | Cloud Run v2 multi-container sidecar definition. |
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

## Testing

The module test suite (`tests/module.tftest.hcl`) uses Terraform's mock provider and runs with `$0` GCP spend and zero cloud credentials:

```bash
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir=terraform/modules/aws-sqs-sns init -backend=false -input=false -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir=terraform/modules/aws-sqs-sns validate -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir=terraform/modules/aws-sqs-sns test -no-color
```

If running directly inside a repository checkout, remove `terraform/modules/aws-sqs-sns/.terraform/` and `terraform/modules/aws-sqs-sns/.terraform.lock.hcl` afterward (or run `make test-unit`, which executes in an isolated temporary copy).

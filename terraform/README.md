# Composable GCP Terraform Modules (`terraform/`)

Each Tier-1 and Tier-2 migration bridge exposes a standalone, direct Git-subpath Terraform module under `terraform/modules/<bridge-slug>`:

```hcl
module "sqs_bridge" {
  source = "github.com/mdhedley/cloud-migration-bridges//terraform/modules/aws-sqs-sns?ref=v0.5.1"
  # ...
}
```

## Module Catalog

| Subpath | Provisions Backing GCP Resources | Supported `deployment_topology` Modes | Specification |
|---|---|---|---|
| [`terraform/modules/_shared`](modules/_shared/README.md) | Reusable base module: hardened sidecar specs, VPC-internal Cloud Run service, Layer 4 audit bucket/sink, WIF/KMS IAM, custom Pub/Sub Seek role | `sidecar_spec`, `cloud_run_internal`, `resources_only` | [`03-terraform-and-deployment-topologies.md`](../docs/architecture/03-terraform-and-deployment-topologies.md) |
| `terraform/modules/aws-dynamodb` | Firestore Enterprise / Spanner / Bigtable + GSIs + TTL + Change Streams | `sidecar_spec`, `cloud_run_internal`, `resources_only` | [`01-aws-dynamodb.md`](../docs/specs/tier-1/01-aws-dynamodb.md) |
| `terraform/modules/azure-cosmos-nosql` | Firestore Enterprise / Spanner / Bigtable + Indexes + Change Feed | `sidecar_spec`, `cloud_run_internal`, `resources_only` | [`02-azure-cosmos-nosql.md`](../docs/specs/tier-1/02-azure-cosmos-nosql.md) |
| `terraform/modules/aws-sqs-sns` | Pub/Sub Topics, Subscriptions, DLQs, Filters (+ Cloud Tasks delay queue) | `sidecar_spec`, `cloud_run_internal`, `resources_only` | [`03-aws-sqs-sns.md`](../docs/specs/tier-1/03-aws-sqs-sns.md) |
| `terraform/modules/azure-servicebus-queues` | Pub/Sub Topics, Subscriptions, DLQs (+ Firestore Sessions, Cloud Tasks) | `sidecar_spec`, `cloud_run_internal`, `resources_only` | [`04-azure-servicebus-queues.md`](../docs/specs/tier-1/04-azure-servicebus-queues.md) |
| `terraform/modules/aws-eventbridge` | Eventarc Buses/Enrollments + Pub/Sub Topics & Subscriptions | `sidecar_spec`, `cloud_run_internal`, `resources_only` | [`05-aws-eventbridge.md`](../docs/specs/tier-1/05-aws-eventbridge.md) |
| `terraform/modules/azure-eventgrid` | Eventarc + Pub/Sub Topics & Push/Pull Subscriptions | `sidecar_spec`, `cloud_run_internal`, `resources_only` | [`06-azure-eventgrid.md`](../docs/specs/tier-1/06-azure-eventgrid.md) |
| `terraform/modules/aws-kinesis` | Pub/Sub Ordered Topics, Virtual-Shard Subscriptions, Snapshots | `sidecar_spec`, `cloud_run_internal`, `resources_only` | [`07-aws-kinesis.md`](../docs/specs/tier-1/07-aws-kinesis.md) |
| `terraform/modules/azure-eventhubs` | Pub/Sub Ordered Topics, Partitioned Subscriptions | `sidecar_spec`, `cloud_run_internal`, `resources_only` | [`08-azure-eventhubs.md`](../docs/specs/tier-1/08-azure-eventhubs.md) |
| `terraform/modules/azure-blob-storage` | GCS Buckets, Staging Lifecycle Rules, Pub/Sub Notifications | `sidecar_spec`, `cloud_run_internal`, `resources_only` | [`09-azure-blob-storage.md`](../docs/specs/tier-1/09-azure-blob-storage.md) |
| `terraform/modules/aws-s3-advanced` | GCS Buckets, Multipart Abort Lifecycle, Eventarc Notifications | `sidecar_spec`, `cloud_run_internal`, `resources_only` | [`10-aws-s3-advanced.md`](../docs/specs/tier-1/10-aws-s3-advanced.md) |
| `terraform/modules/secrets-config-kms` | Secret Manager Secrets, Parameter Manager, Cloud KMS KeyRings/Keys | `sidecar_spec`, `cloud_run_internal`, `resources_only` | [`11-secrets-config-kms.md`](../docs/specs/tier-1/11-secrets-config-kms.md) |
| `terraform/modules/serverless-runtime-shims` | Cloud Run v2 Services (`concurrency=1` Lambda safe default), Eventarc Triggers | `sidecar_spec`, `cloud_run_internal`, `resources_only` | [`12-serverless-runtime-shims.md`](../docs/specs/tier-1/12-serverless-runtime-shims.md) |
| `terraform/modules/genai-bedrock-aoai` | Optional Model Armor Template, Vertex AI & Model Armor IAM (`F48` Model Garden routing) | `sidecar_spec`, `cloud_run_internal`, `resources_only` | [`01-genai-bedrock-aoai.md`](../docs/specs/tier-2/01-genai-bedrock-aoai.md) |
| `terraform/modules/workflows-stepfunctions` | Cloud Workflows, Cloud Tasks & Eventarc Callback Wiring | `sidecar_spec`, `cloud_run_internal`, `resources_only` | [`02-workflows-stepfunctions.md`](../docs/specs/tier-2/02-workflows-stepfunctions.md) |
| `terraform/modules/identity-cognito-entra` | Cloud Identity Platform, Cloud Run Blocking Functions & Firestore Overflow Store | `sidecar_spec`, `cloud_run_internal`, `resources_only` | [`03-identity-cognito-entra.md`](../docs/specs/tier-2/03-identity-cognito-entra.md) |

See [`docs/architecture/03-terraform-and-deployment-topologies.md`](../docs/architecture/03-terraform-and-deployment-topologies.md) for the uniform `variables.tf` / `outputs.tf` interface and Stage 1 → Stage 3 `resources_only` upgrade path.

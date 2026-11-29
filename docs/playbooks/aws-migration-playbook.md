# AWS to Google Cloud Migration Playbook

End-to-end migration playbook for moving an AWS workload (`DynamoDB`, `SQS`/`SNS`, `EventBridge`, `S3`, `Secrets Manager`/`KMS`, and `Lambda`) onto Google Cloud Platform (`Cloud Run`, `Firestore`/`Cloud Spanner`, `Cloud Pub/Sub`, `Eventarc`, `Cloud Storage`, and `Secret Manager`/`Cloud KMS`) without a Day-1 rewrite. The default recommended evolution path is **Stage 1 (`sidecar_spec`) &rarr; Stage 3 (`resources_only`)**, with **Stage 2** (`core` + Tier-A stateful SDKs + `tools/sdkgen`-generated Tier-B thin envelopes) as an optional accelerator.

For Stage 1 &rarr; Stage 3 mechanics, see the [Stage 1 to Stage 3 Evolution Walkthrough](stage1-to-stage3-evolution.md), the [Tier-B Conformance Matrix](../../sdks/TIER_B_CONFORMANCE_MATRIX.md), and the [Compatibility Portal](../portal/index.html).

---

## Target Architecture & Canonical Reconciled Ports

| AWS Source Service | Bridge Slug & Module | Canonical Port(s) | GCP Backing Target (`BILINGUAL_NATIVE`) | Spec & Manifest |
|---|---|---|---|---|
| Amazon `DynamoDB` + Streams | `//terraform/modules/aws-dynamodb` | `:8081` | Firestore Enterprise (`firestore-native`, optional `cloud-spanner` / `cloud-bigtable`) | [Spec](../specs/tier-1/01-aws-dynamodb.md) &middot; [Manifest](../../manifests/aws-dynamodb.manifest.json) |
| Amazon `SQS` + `SNS` | `//terraform/modules/aws-sqs-sns` | `:8083` | Cloud Pub/Sub (`pubsub`) + Cloud Tasks | [Spec](../specs/tier-1/03-aws-sqs-sns.md) &middot; [Manifest](../../manifests/aws-sqs-sns.manifest.json) |
| Amazon `EventBridge` | `//terraform/modules/aws-eventbridge` | `:8085` | Eventarc + Cloud Pub/Sub | [Spec](../specs/tier-1/05-aws-eventbridge.md) &middot; [Manifest](../../manifests/aws-eventbridge-kinesis.manifest.json) |
| Amazon `S3` | `//terraform/modules/aws-s3-advanced` | `:8090` | Cloud Storage (`gcs`) | [Spec](../specs/tier-1/10-aws-s3-advanced.md) &middot; [Manifest](../../manifests/storage-s3-azureblob.manifest.json) |
| AWS `Secrets Manager` / `SSM` / `KMS` | `//terraform/modules/secrets-config-kms` | `:8091` | Secret Manager + Parameter Manager + Cloud KMS | [Spec](../specs/tier-1/11-secrets-config-kms.md) &middot; [Manifest](../../manifests/secrets-kms-serverless.manifest.json) |
| AWS `Lambda` Runtime / API Gateway / Eventarc Shim | `//terraform/modules/serverless-runtime-shims` | `:8080` / `:9001` | Cloud Run + Eventarc + Pub/Sub Push | [Spec](../specs/tier-1/12-serverless-runtime-shims.md) &middot; [Manifest](../../manifests/secrets-kms-serverless.manifest.json) |

---

## Phase 0: Readiness Scan & Starter Terraform

Run `bridge-compass` against your AWS service codebase before provisioning GCP infrastructure:

```bash
bridge-compass scan ./services/aws-orders --format markdown --output aws-orders-readiness.md
bridge-compass init-terraform ./services/aws-orders --out-dir ./infra/aws-orders-tf --topology sidecar_spec
bridge-compass plan-evolution ./services/aws-orders --target-stage 3 --to-category0 --format markdown
```

---

## Stage 1: Day-1 Cloud Run Cutover (Zero Application Code Changes)

### 1.1 Identity & 4-Layer Audit (`FEDERATED_PRINCIPAL`)

Production AWS workloads default to `AUTH_MODE=FEDERATED_PRINCIPAL` (never `WORKLOAD_PASSTHROUGH` on non-loopback `cloud_run_internal`):
1. Unmodified AWS SDKs (`boto3`, `@aws-sdk/*`, AWS SDK for Java v2, AWS SDK for .NET, `aws-sdk-go-v2`) send `AssumeRoleWithWebIdentity` / `AssumeRole` and `AWS4-HMAC-SHA256` SigV4 requests to the bridge's built-in STS broker.
2. The bridge exchanges verified OIDC tokens via GCP Workload/Workforce Identity Federation (`sts.googleapis.com`) using `singleflight` caching and Cloud KMS-sealed stateless STS session tokens.
3. Every operation records **4-Layer Cloud Audit Attribution**:
   - Layer 1: GCP IAM `principalSubject` via federated identity.
   - Layer 2: `X-Goog-Request-Reason` RPC metadata header.
   - Layer 3: GCS `x-goog-custom-audit-*` metadata and Spanner `RequestTag` annotations.
   - Layer 4: Structured `bridge.audit.v1` events written to a locked Cloud Logging bucket (`audit_profile = "compliance_strict"`).

### 1.2 Environment Overrides & Reconciled Ports

Inject `output.app_env_vars` into your Cloud Run application container alongside the Go sidecar (`127.0.0.1`) so AWS SDKs route cleanly without DNS hacks or TLS interception:

```bash
AUTH_MODE=FEDERATED_PRINCIPAL
SCHEMA_MODE=BILINGUAL_NATIVE
AUTO_PROVISION_DEV=false

AWS_ENDPOINT_URL_DYNAMODB=http://127.0.0.1:8081
AWS_ENDPOINT_URL_DYNAMODB_STREAMS=http://127.0.0.1:8081
AWS_ENDPOINT_URL_SQS=http://127.0.0.1:8083
AWS_ENDPOINT_URL_SNS=http://127.0.0.1:8083
AWS_ENDPOINT_URL_EVENTBRIDGE=http://127.0.0.1:8085
AWS_ENDPOINT_URL_S3=http://127.0.0.1:8090
AWS_ENDPOINT_URL_SECRETS_MANAGER=http://127.0.0.1:8091
AWS_ENDPOINT_URL_SSM=http://127.0.0.1:8091
AWS_ENDPOINT_URL_KMS=http://127.0.0.1:8091
AWS_ENDPOINT_URL_STS=http://127.0.0.1:8081
AWS_LAMBDA_RUNTIME_API=127.0.0.1:9001
```

### 1.3 Critical Cloud Run & Terraform Runtime Guardrails

- **AWS Lambda Concurrency Safety (`concurrency = 1`)**: [`//terraform/modules/serverless-runtime-shims`](../../terraform/modules/serverless-runtime-shims/README.md) automatically defaults `max_instance_request_concurrency = 1` when `source_runtime = "aws-lambda"` so Cloud Run mirrors single-invocation-per-sandbox isolation (`:8080` ingress + `:9001` Lambda Runtime/Extensions/Telemetry API) and safely translates Eventarc `%2B` encoded attributes.
- **SQS Visibility-Timeout Heartbeat CPU (`cpu_idle = false`)**: [`//terraform/modules/aws-sqs-sns`](../../terraform/modules/aws-sqs-sns/README.md) sets `cpu_idle = false` in [`terraform/modules/_shared`](../../terraform/modules/_shared/README.md) so background Pub/Sub lease extension (`ModifyAckDeadline`) never stalls between HTTP requests, and provisions the custom `pubsub.subscriptions.seek` IAM role for queue purging.
- **S3 `aws-chunked` & Tagging Parity**: [`//terraform/modules/aws-s3-advanced`](../../terraform/modules/aws-s3-advanced/README.md) strips `aws-chunked` from `Content-Encoding` during streaming uploads (`O(1)` heap up to `5 GiB`) and returns HTTP `200 <Tagging><TagSet/></Tagging>` for untagged objects.

```hcl
module "orders_ddb" {
  source = "git::https://github.com/mdhedley/gcp-migration-bridges.git//terraform/modules/aws-dynamodb?ref=v0.1.0"

  project_id          = var.gcp_project_id
  region              = "us-central1"
  name_prefix         = "aws-orders"
  deployment_topology = "sidecar_spec"
  auth_mode           = "FEDERATED_PRINCIPAL"
  schema_mode         = "BILINGUAL_NATIVE"
  auto_provision_dev  = false
  backend_profile     = "firestore-native"
  workload_sa_email   = google_service_account.orders_worker.email
}

module "orders_sqs" {
  source = "git::https://github.com/mdhedley/gcp-migration-bridges.git//terraform/modules/aws-sqs-sns?ref=v0.1.0"

  project_id          = var.gcp_project_id
  region              = "us-central1"
  name_prefix         = "aws-orders"
  deployment_topology = "sidecar_spec"
  auth_mode           = "FEDERATED_PRINCIPAL"
  schema_mode         = "BILINGUAL_NATIVE"
  auto_provision_dev  = false
  workload_sa_email   = google_service_account.orders_worker.email
}

module "orders_lambda_shim" {
  source = "git::https://github.com/mdhedley/gcp-migration-bridges.git//terraform/modules/serverless-runtime-shims?ref=v0.1.0"

  project_id                       = var.gcp_project_id
  region                           = "us-central1"
  name_prefix                      = "aws-orders"
  source_runtime                   = "aws-lambda"
  max_instance_request_concurrency = 1
  deployment_topology              = "sidecar_spec"
  auth_mode                        = "FEDERATED_PRINCIPAL"
  workload_sa_email                = google_service_account.orders_worker.email
}
```

---

## Stage 2 (Optional): Retire Sidecars with Stage 2 SDKs (1-Line Import Swap)

For low-call-density event/serverless bridges (`EventBridge`, `Kinesis`, `Lambda` shim), you can cut over directly from Stage 1 to Stage 3 (`resources_only`), or use the deterministic `tools/sdkgen`-generated Tier-B thin envelopes. For high-call-density stateful services (`DynamoDB`, `SQS`/`SNS`, `S3`, `Secrets`/`KMS`), swap `boto3` / `@aws-sdk/*` / `aws-sdk-go-v2` imports for the Tier-A Stage 2 packages to move directly onto in-process gRPC against the **same** live `BILINGUAL_NATIVE` Firestore/Spanner tables, Pub/Sub topics, and GCS buckets:

| Service | Python | TypeScript | Java 21 | C# / .NET 8 | Go 1.24 |
|---|---|---|---|---|---|
| `DynamoDB` | `gcp-migration-bridges-aws-dynamodb` | `@gcp-migration-bridges/aws-dynamodb` | `dev.gcpbridges:aws-dynamodb` | `GcpMigrationBridges.Aws.DynamoDb` | `sdks/go/awsdynamodb` |
| `SQS` / `SNS` | `gcp-migration-bridges-aws-sqs-sns` | `@gcp-migration-bridges/aws-sqs-sns` | `dev.gcpbridges:aws-sqs-sns` | `GcpMigrationBridges.Aws.SqsSns` | `sdks/go/awssqssns` |
| `EventBridge` | `gcp-migration-bridges-aws-eventbridge` | `@gcp-migration-bridges/aws-eventbridge` | `dev.gcpbridges:aws-eventbridge` | `GcpMigrationBridges.Aws.EventBridge` | `sdks/go/awseventbridge` |
| `S3` | `gcp-migration-bridges-aws-s3-advanced` | `@gcp-migration-bridges/aws-s3-advanced` | `dev.gcpbridges:aws-s3-advanced` | `GcpMigrationBridges.Aws.S3Advanced` | `sdks/go/s3adv` |
| `Secrets` / `KMS` | `gcp-migration-bridges-secrets-config-kms` | `@gcp-migration-bridges/secrets-config-kms` | `dev.gcpbridges:secrets-config-kms` | `GcpMigrationBridges.SecretsConfigKms` | `sdks/go/secretskms` |
| `Lambda` Shim | `gcp-migration-bridges-serverless-runtime-shims` | `@gcp-migration-bridges/serverless-runtime-shims` | `dev.gcpbridges:serverless-runtime-shims` | `GcpMigrationBridges.Serverless` | `sdks/go/serverless` |

```python
from gcp_migration_bridges.core import AuditActor
from gcp_migration_bridges.aws.dynamodb import DynamoDBBridgeClient
from gcp_migration_bridges.aws.sqs_sns import SQSBridgeClient

ddb = DynamoDBBridgeClient(project_id="my-gcp-prod")
sqs = SQSBridgeClient(project_id="my-gcp-prod")

with ddb.with_audit_actor(AuditActor(actor="user:alice@corp.com", reason="checkout")):
    ddb.put_item(TableName="Orders", Item={"PK": {"S": "ORD#42"}, "status": {"S": "PAID"}})
    # Escape hatch to google.cloud.firestore.Client on the exact same live database:
    fs_client = ddb.native
```

---

## Stage 3: Native GCP & Sidecar Retirement (`resources_only`)

1. Migrate remaining call sites onto native `google-cloud-firestore` / `google-cloud-spanner`, `google-cloud-pubsub`, `google-cloud-storage`, and Cloud Run native HTTP handlers.
2. Update each Terraform module above to `deployment_topology = "resources_only"` and re-run `terraform apply` to retire sidecars with zero data movement.
3. Verify locally before merging:

```bash
make fmt-check
make lint
make test-unit
make test-integration
```

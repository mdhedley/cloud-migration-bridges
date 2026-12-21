# Stage 1 &rarr; Stage 3 Evolution Walkthrough (`resources_only` Default, Optional Stage 2)

This guide details the zero-ETL progression from **Stage 1** (drop-in Go wire sidecar) directly to **Stage 3** (pure Google Cloud SDKs with `deployment_topology = "resources_only"` sidecar retirement) as the **default recommended migration path**, with **Stage 2** (in-process 5-language wrapper SDKs with `.native` escape hatches and `with_audit_actor`) available as an optional accelerator for high-call-density stateful workloads.

For architectural background, see [Three-Stage Evolution Model](../architecture/02-three-stage-evolution-model.md) and [`bridge-compass` Architecture](../architecture/05-bridge-compass-and-conformance.md).

---

## Phase 0: Pre-Flight Assessment with `bridge-compass`

Build or invoke `bridge-compass` from [`tools/bridge-compass/`](../../tools/bridge-compass/cmd/bridge-compass/main.go) against your application repository:

```bash
# 1. Static scan across Python, TypeScript, Java, C#/.NET, Go, and IaC
bridge-compass scan ./my-service --format markdown --output readiness-report.md
bridge-compass scan ./my-service --format json --output readiness-report.json

# 2. Generate starter composable Terraform targeting Stage 1 localhost sidecar
bridge-compass init-terraform ./my-service --out-dir ./infra/gcp-bridges --topology sidecar_spec

# 3. Generate a Stage 1 -> Stage 3 evolution plan (or Category 0 native GCP graduation checklist)
bridge-compass plan-evolution ./my-service --target-stage 3 --format markdown --output evolution-plan.md
bridge-compass plan-evolution ./my-service --to-category0 --format markdown --output category0-plan.md
```

`bridge-compass scan` classifies each detected SDK call into four verdicts:
- `PASS_NATIVE_GCP`: Native or Category 0 GCP endpoint (`lifecycleStatus: "maintenance_category0_available"`, steered via `category0Target`) with no bridge sidecar needed for greenfield cutovers.
- `PASS_STAGE1`: Fully supported via Stage 1 Go sidecar and optional Stage 2 wrapper.
- `WARN_CONFIG_OR_SCALE`: Supported with explicit scaling/config considerations (for example, Pub/Sub ordering throughput, GCS 32-ary `Compose`, `ddl_guarded` DDL operations, or `cpu_idle = false`).
- `BLOCKER_UNSUPPORTED`: Requires redesign or explicit Stage 3 refactoring prior to cutover (surfaced with manifest `remediation` guidance).

---

## Stage 1: Zero-Code Sidecar Cutover (`sidecar_spec`)

1. Apply the generated Terraform from `init-terraform` (wrapping [`terraform/modules/_shared`](../../terraform/modules/_shared/README.md)) with `deployment_topology = "sidecar_spec"`, `auth_mode = "FEDERATED_PRINCIPAL"`, `schema_mode = "BILINGUAL_NATIVE"`, and `auto_provision_dev = false`.
2. Attach `output.cloud_run_sidecar_container` (for Cloud Run multi-container) or `output.k8s_native_sidecar_spec` (for GKE 1.29+ native sidecars) alongside your unmodified application container.
3. Inject `output.app_env_vars` (`AWS_ENDPOINT_URL_*` or Azure endpoint overrides) so SDK traffic stays on loopback `127.0.0.1:<port>` (or use `deployment_topology = "cloud_run_internal"` for shared VPC-internal gateways with `FEDERATED_PRINCIPAL` or `VERIFIED_HMAC_MAPPING`; `WORKLOAD_PASSTHROUGH` is rejected on `cloud_run_internal`).

Because `SCHEMA_MODE=BILINGUAL_NATIVE` is the default, every Stage 1 write lands in clean, idiomatic Firestore documents, Cloud Spanner rows, Pub/Sub messages, and GCS objects that Stage 2 and Stage 3 consumers can read directly without re-migration.

---

## Stage 2 (Optional Accelerator): Retire the Sidecar with 5-Language Wrapper SDKs

For stateless, event-driven, and low-call-density workloads (including Tier-B bridges `aws-eventbridge`, `azure-eventgrid`, `aws-kinesis`, `azure-eventhubs`, `serverless-runtime-shims`, and Tier-2 bridges), **skip directly from Stage 1 (`sidecar_spec`) to Stage 3 (`resources_only`)**, optionally using the shared `Stage2SDKConfig` / `Stage2Envelope` helper in `sdks/*/core` when typed `stage2_sdk_config` binding and audit headers are desired. For high-call-density stateful data planes (the 7 stateful **Tier-A** bridges — `aws-dynamodb`, `azure-cosmos-nosql`, `aws-sqs-sns`, `azure-servicebus-queues`, `azure-blob-storage`, `aws-s3-advanced`, `secrets-config-kms` — plus `sdks/*/core`), Stage 2 replaces the localhost Go sidecar hop with in-process gRPC wrappers across all 5 languages while preserving `with_audit_actor` principal attribution and typed `.native` escape hatches. *(Per-language client operation coverage varies across packages — check the [Per-Language Stage 2 Maturity & Implemented Operation Coverage](../../sdks/README.md#per-language-stage-2-maturity--implemented-operation-coverage) table and `manifests/*.manifest.json` before adopting **Preview** wrappers such as `.NET` S3/SecretsKms/Blob/DynamoDB or `Go` DynamoDB/S3/SecretsKms/Blob, and use `.native` or the Stage 1 sidecar for uncovered operations.)*

| Language | Package / Module Pattern | Escape Hatch | Scoped Principal Attribution |
|---|---|---|---|
| Python | `cloud-migration-bridges-<slug>` | `client.native` | `client.with_audit_actor(...)` |
| TypeScript | `@cloud-migration-bridges/<slug>` | `client.native` | `client.withAuditActor(...)` |
| Java 21 | `io.github.mdhedley:<slug>` | `client.nativeClient()` | `client.withAuditActor(...)` |
| C# / .NET 8 | `CloudMigrationBridges.<Cloud>.<Service>` | `client.NativeClient` | `client.WithAuditActor(...)` / `ForAuditActor(...)` |
| Go 1.24 | `github.com/mdhedley/cloud-migration-bridges/sdks/go/<compact>` | `client.Native()` | `core.WithAuditActor(ctx, ...)` |

### Cross-Language `.native` & `with_audit_actor` Examples

**Python (`cloud-migration-bridges-aws-dynamodb`)**:

```python
from cloud_migration_bridges.core import AuditActor
from cloud_migration_bridges.aws.dynamodb import DynamoDBBridgeClient

client = DynamoDBBridgeClient(project_id="prod-gcp-app")
with client.with_audit_actor(AuditActor(actor="user:alice@corp.com", reason="order-lookup")):
    item = client.get_item(TableName="Orders", Key={"PK": {"S": "ORD#1001"}})

# Progressive Stage 3 escape hatch using the exact same Firestore client:
firestore_client = client.native
```

**TypeScript (`@cloud-migration-bridges/aws-dynamodb`)**:

```ts
import { DynamoDBBridgeClient, GetItemCommand } from "@cloud-migration-bridges/aws-dynamodb";

const client = new DynamoDBBridgeClient({ projectId: "prod-gcp-app" });
await client.withAuditActor(
  { actor: "user:alice@corp.com", reason: "order-lookup" },
  async () => {
    await client.send(new GetItemCommand({ TableName: "Orders", Key: { PK: { S: "ORD#1001" } } }));
  },
);

// Direct access to @google-cloud/firestore Firestore instance:
const nativeFirestore = client.native;
```

**Java 21 (`io.github.mdhedley:aws-dynamodb`)**:

```java
import io.github.mdhedley.cloudmigrationbridges.aws.dynamodb.DynamoDbBridgeClient;
import io.github.mdhedley.cloudmigrationbridges.core.AuditActor;
import io.github.mdhedley.cloudmigrationbridges.core.AuditScope;

try (DynamoDbBridgeClient client = DynamoDbBridgeClient.builder().projectId("prod-gcp-app").build();
     AuditScope scope = client.withAuditActor(
         AuditActor.builder().actor("user:alice@corp.com").reason("order-lookup").build())) {
    // Stage 2 call + Stage 3 native Google Cloud Firestore handle:
    var nativeFirestore = client.nativeClient();
}
```

**C# / .NET 8 (`CloudMigrationBridges.Azure.Cosmos`)**:

```csharp
using CloudMigrationBridges.Azure.Cosmos;
using CloudMigrationBridges.Core;

using var client = new GcpCosmosClient(new CosmosBridgeOptions { ProjectId = "prod-gcp-app" });
using (client.WithAuditActor(new AuditActor { Actor = "user:alice@corp.com", Reason = "order-lookup" }))
{
    var container = client.GetContainer("commerce", "Orders");
    // Stage 3 escape hatch to Google.Cloud.Firestore.FirestoreDb:
    var nativeFirestoreDb = client.NativeClient;
}
```

**Go 1.24 (`sdks/go/awsdynamodb` & `sdks/go/s3adv`)**:

```go
import (
	"context"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/awsdynamodb"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
)

client, err := awsdynamodb.NewClient(ctx, awsdynamodb.Options{ProjectID: "prod-gcp-app"})
if err != nil {
	return err
}
ctx = core.WithAuditActor(ctx, core.AuditActor{Actor: "user:alice@corp.com", Reason: "order-lookup"})
nativeFs := client.Native()
```

---

## Stage 3: Native GCP & Sidecar Retirement (`resources_only`)

Once all call sites in a service have moved off Stage 1 wire protocols (and optionally off Stage 2 wrappers onto native `google-cloud-*`, `@google-cloud/*`, `Google.Cloud.*`, or `cloud.google.com/go/*` libraries):

1. Re-run `bridge-compass plan-evolution ./my-service --target-stage 3 --format markdown` to confirm zero remaining Stage 1 dependencies.
2. Switch Terraform `deployment_topology` from `"sidecar_spec"` (or `"cloud_run_internal"`) to `"resources_only"`:

```hcl
module "orders_dynamodb" {
  source = "git::https://github.com/mdhedley/cloud-migration-bridges.git//terraform/modules/aws-dynamodb?ref=v0.5.0"

  project_id          = var.gcp_project_id
  region              = "us-central1"
  name_prefix         = "orders"
  deployment_topology = "resources_only"
  schema_mode         = "BILINGUAL_NATIVE"
  auth_mode           = "FEDERATED_PRINCIPAL"
  audit_profile       = "compliance_strict"
  workload_sa_email   = google_service_account.orders_app.email
}
```

3. Apply Terraform: `terraform apply` removes the sidecar/Cloud Run bridge outputs while preserving all backing Firestore databases, Spanner tables, Pub/Sub topics/subscriptions, GCS buckets, Secret Manager secrets, KMS keys, IAM bindings, and `bridge.audit.v1` sinks with **zero resource recreation and zero data migration**.
4. Remove the sidecar container definition from your Cloud Run / GKE Pod spec and validate locally with `Makefile` targets:

```bash
make fmt-check
make lint
make test-unit
make test-integration
```

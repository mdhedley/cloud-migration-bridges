# Microsoft Azure to Google Cloud Migration Playbook

End-to-end migration playbook for moving a Microsoft Azure workload (`.NET` on `AKS`, `Cosmos DB`, `Service Bus`, `Blob Storage`, `Event Grid`, `Key Vault`, and `Azure Functions`) onto Google Cloud Platform (`GKE Autopilot` / `Cloud Run`, `Firestore` / `Cloud Spanner`, `Cloud Pub/Sub`, `Cloud Storage`, `Eventarc`, and `Secret Manager`) with zero Day-1 data migration. The default recommended evolution path is **Stage 1 (`sidecar_spec`) &rarr; Stage 3 (`resources_only`)**, with **Stage 2** (`core` + Tier-A stateful SDKs) as an optional accelerator.

For Stage 1 &rarr; Stage 3 mechanics, see the [Stage 1 to Stage 3 Evolution Walkthrough](stage1-to-stage3-evolution.md) and the [Compatibility Portal](../portal/index.html).

---

## Target Architecture & Canonical Reconciled Ports

| Azure Source Service | Bridge Slug & Module | Canonical Port(s) | GCP Backing Target (`BILINGUAL_NATIVE`) | Spec & Manifest |
|---|---|---|---|---|
| Azure `Cosmos` DB (NoSQL SQL + Table API) | `//terraform/modules/azure-cosmos-nosql` | `:8082` | Firestore Enterprise (`firestore-native`, optional `cloud-spanner` / `cloud-bigtable`) | [Spec](../specs/tier-1/02-azure-cosmos-nosql.md) &middot; [Manifest](../../manifests/azure-cosmos-nosql.manifest.json) |
| Azure `Service Bus` + Queue Storage | `//terraform/modules/azure-servicebus-queues` | `:8084` (HTTP/WS), `:5672` (AMQP TCP) | Cloud Pub/Sub (`pubsub`) + Firestore Sessions | [Spec](../specs/tier-1/04-azure-servicebus-queues.md) &middot; [Manifest](../../manifests/azure-servicebus-queues.manifest.json) |
| Azure `Event Grid` | `//terraform/modules/azure-eventgrid` | `:8086` | Eventarc + Cloud Pub/Sub | [Spec](../specs/tier-1/06-azure-eventgrid.md) &middot; [Manifest](../../manifests/azure-eventgrid-eventhubs.manifest.json) |
| Azure `Blob` Storage | `//terraform/modules/azure-blob-storage` | `:8089` | Cloud Storage (`gcs`) | [Spec](../specs/tier-1/09-azure-blob-storage.md) &middot; [Manifest](../../manifests/storage-s3-azureblob.manifest.json) |
| Azure Key Vault & App Configuration | `//terraform/modules/secrets-config-kms` | `:8091` | Secret Manager + Parameter Manager + Cloud KMS | [Spec](../specs/tier-1/11-secrets-config-kms.md) &middot; [Manifest](../../manifests/secrets-kms-serverless.manifest.json) |
| Azure `Functions` Isolated Worker Shim | `//terraform/modules/serverless-runtime-shims` | `:8080` | Cloud Run + Eventarc + Pub/Sub Push | [Spec](../specs/tier-1/12-serverless-runtime-shims.md) &middot; [Manifest](../../manifests/secrets-kms-serverless.manifest.json) |

---

## Phase 0: Readiness Scan & Starter Terraform

Run `bridge-compass` on your `.NET` / AKS solution to score compatibility and generate Stage 1 Terraform:

```bash
bridge-compass scan ./services/azure-fulfillment --format markdown --output azure-readiness.md
bridge-compass init-terraform ./services/azure-fulfillment --out-dir ./infra/azure-fulfillment-tf --topology sidecar_spec
bridge-compass plan-evolution ./services/azure-fulfillment --target-stage 3 --to-category0 --format markdown
```

---

## Stage 1: Day-1 GKE Autopilot & Cloud Run Cutover (Zero Code Rewrite)

### 1.1 Federated Identity (`FEDERATED_PRINCIPAL`) & 4-Layer Audit

1. Under `AUTH_MODE=FEDERATED_PRINCIPAL`, the bridge verifies incoming Microsoft Entra ID / OIDC Bearer JWTs against `oidc_jwks_uri` and `oidc_issuer` and exchanges caller identity via GCP Workforce/Workload Identity Federation (`sts.googleapis.com`).
2. `WORKLOAD_PASSTHROUGH` is strictly restricted to loopback `127.0.0.1` headless workers and is rejected by Terraform validation when `deployment_topology = "cloud_run_internal"`.
3. Every Cosmos, Service Bus, Blob, Event Grid, and Key Vault request emits **4-Layer Audit Attribution** (`principalSubject`, `X-Goog-Request-Reason`, GCS `x-goog-custom-audit-*`, and `bridge.audit.v1` locked sinks).

### 1.2 Environment Overrides & Wire-Protocol Guarantees

Inject `output.app_env_vars` into your `.NET` deployment on GKE Autopilot (using `output.k8s_native_sidecar_spec`) or Cloud Run (`output.cloud_run_sidecar_container`):

```bash
AUTH_MODE=FEDERATED_PRINCIPAL
SCHEMA_MODE=BILINGUAL_NATIVE
AUTO_PROVISION_DEV=false

COSMOS_ENDPOINT=https://127.0.0.1:8082
AZURE_STORAGE_TABLE_ENDPOINT=https://127.0.0.1:8082/bridge
AZURE_SERVICEBUS_FULLY_QUALIFIED_NAMESPACE=127.0.0.1:8084
AZURE_STORAGE_QUEUE_ENDPOINT=http://127.0.0.1:8084/devstoreaccount1
EVENTGRID_TOPIC_ENDPOINT=http://127.0.0.1:8086/api/events
AZURE_STORAGE_BLOB_ENDPOINT=http://127.0.0.1:8089/gcpbridge
AZURE_KEYVAULT_URL=http://127.0.0.1:8091
AZURE_APPCONFIG_ENDPOINT=http://127.0.0.1:8091
```

Key reconciled wire behaviors guaranteed by the Stage 1 Azure bridges:
- **Cosmos DB Native Loopback HTTPS (`F46a`) & Gateway Mode**: `azure-cosmos-nosql` serves native loopback HTTPS on `https://127.0.0.1:8082/` and exposes its CA certificate at `GET /_explorer/emulator.pem` (mirroring the official Cosmos emulator trust pattern). Always configure official Cosmos SDKs in **Gateway mode** (`ConnectionMode.Gateway`, `enableEndpointDiscovery: false`; see [`examples/quickstart-cosmos/`](../../examples/quickstart-cosmos/README.md)).
- **Service Bus AMQP WebSockets (`TransportType=AmqpWebSockets`)**: On Cloud Run (`sidecar_spec` or `cloud_run_internal`), configure `ServiceBusClientOptions { TransportType = ServiceBusTransportType.AmqpWebSockets }` over `:8084` (since Cloud Run ingress speaks HTTP/WebSockets; raw AMQP TCP `:5672` is available on `127.0.0.1:5672` in GKE native sidecars). [`//terraform/modules/azure-servicebus-queues`](../../terraform/modules/azure-servicebus-queues/README.md) sets `cpu_idle = false` automatically so lock renewal never throttles.
- **Mixed-Endian `.NET Guid` Lock Tokens**: The Service Bus AMQP 1.0 bridge encodes and decodes 16-byte `delivery-tag` lock tokens using `.NET Guid` mixed-endian byte order (`Data1`/`Data2`/`Data3` little-endian, `Data4` big-endian) for lossless interoperability with `Azure.Messaging.ServiceBus`.
- **Blob Storage 32-ary GCS `Compose` & CRC-64/NVME**: [`//terraform/modules/azure-blob-storage`](../../terraform/modules/azure-blob-storage/README.md) computes Rocksoft CRC-64/NVME little-endian checksums for `x-ms-content-crc64` and executes hierarchical 32-ary GCS `Compose` trees whenever `CommitBlockList` exceeds 32 staged blocks.

```hcl
module "fulfillment_cosmos" {
  source = "git::https://github.com/mdhedley/cloud-migration-bridges.git//terraform/modules/azure-cosmos-nosql?ref=v0.5.0"

  project_id          = var.gcp_project_id
  region              = "us-central1"
  name_prefix         = "az-fulfill"
  deployment_topology = "sidecar_spec"
  auth_mode           = "FEDERATED_PRINCIPAL"
  schema_mode         = "BILINGUAL_NATIVE"
  auto_provision_dev  = false
  workload_sa_email   = google_service_account.fulfillment_app.email
}

module "fulfillment_servicebus" {
  source = "git::https://github.com/mdhedley/cloud-migration-bridges.git//terraform/modules/azure-servicebus-queues?ref=v0.5.0"

  project_id          = var.gcp_project_id
  region              = "us-central1"
  name_prefix         = "az-fulfill"
  deployment_topology = "sidecar_spec"
  auth_mode           = "FEDERATED_PRINCIPAL"
  schema_mode         = "BILINGUAL_NATIVE"
  workload_sa_email   = google_service_account.fulfillment_app.email
}

module "fulfillment_functions" {
  source = "git::https://github.com/mdhedley/cloud-migration-bridges.git//terraform/modules/serverless-runtime-shims?ref=v0.5.0"

  project_id          = var.gcp_project_id
  region              = "us-central1"
  name_prefix         = "az-fulfill"
  source_runtime      = "azure-functions"
  deployment_topology = "sidecar_spec"
  auth_mode           = "FEDERATED_PRINCIPAL"
  workload_sa_email   = google_service_account.fulfillment_app.email
}
```

---

## Stage 2 (Optional): Retire Sidecars with `.NET` & Polyglot Stage 2 SDKs

For low-call-density event/serverless bridges (`Event Grid`, `Event Hubs`, `Functions` shim), cut over directly from **Stage 1 Go Gateways to Stage 3 native Google Cloud SDKs** (`resources_only`), optionally using `Stage2SDKConfig` / `Stage2Envelope` in `sdks/*/core` for typed `stage2_sdk_config` binding and audit headers. For high-call-density stateful services (`Cosmos DB`, `Service Bus`, `Blob Storage`, `Key Vault`), replace `Azure.*` / `Microsoft.Azure.Cosmos` packages with our `.NET 8` Tier-A Stage 2 libraries (powered by the shared `bridge-kernel.wasm` query/filter kernel in `CloudMigrationBridges.Core`, requiring `glibc` Linux on containerized hosts, or Python, TypeScript, Java, Go equivalents) to talk directly over gRPC to Firestore, Pub/Sub, and GCS without the sidecar container:

| Azure Service | C# / .NET 8 Package | Python | TypeScript | Java 21 | Go 1.24 |
|---|---|---|---|---|---|
| `Cosmos` DB | `CloudMigrationBridges.Azure.Cosmos` | `cloud-migration-bridges-azure-cosmos-nosql` | `@cloud-migration-bridges/azure-cosmos-nosql` | `io.github.mdhedley:azure-cosmos-nosql` | `sdks/go/azcosmos` |
| `Service Bus` | `CloudMigrationBridges.Azure.ServiceBus` | `cloud-migration-bridges-azure-servicebus-queues` | `@cloud-migration-bridges/azure-servicebus-queues` | `io.github.mdhedley:azure-servicebus-queues` | `sdks/go/azservicebus` |
| `Blob` Storage | `CloudMigrationBridges.Azure.BlobStorage` | `cloud-migration-bridges-azure-blob-storage` | `@cloud-migration-bridges/azure-blob-storage` | `io.github.mdhedley:azure-blob-storage` | `sdks/go/azblob` |
| `Event Grid` *(Stage 1 -> 3 + `core`)* | `CloudMigrationBridges.Core` | `cloud-migration-bridges-core` | `@cloud-migration-bridges/core` | `io.github.mdhedley:core` | `sdks/go/core` |
| `Functions` Shim *(Stage 1 -> 3 + `core`)* | `CloudMigrationBridges.Core` | `cloud-migration-bridges-core` | `@cloud-migration-bridges/core` | `io.github.mdhedley:core` | `sdks/go/core` |

```csharp
using CloudMigrationBridges.Azure.Cosmos;
using CloudMigrationBridges.Azure.ServiceBus;
using CloudMigrationBridges.Core;

using var cosmos = new GcpCosmosClient(new CosmosBridgeOptions
{
    ProjectId = "my-gcp-prod",
    SchemaMode = SchemaMode.BilingualNative,
});
using var sb = new ServiceBusClient(projectId: "my-gcp-prod", schemaMode: SchemaMode.BilingualNative);

using (cosmos.WithAuditActor(new AuditActor { Actor = "user:bob@corp.com", Reason = "shipment-update" }))
{
    var container = cosmos.GetContainer("fulfillment", "Shipments");
    // .NativeClient exposes Google.Cloud.Firestore.FirestoreDb directly:
    var firestoreDb = cosmos.NativeClient;
}
```

---

## Stage 3: Native GCP & Sidecar Retirement (`resources_only`)

1. Gradually replace Stage 2 wrapper calls using `.NativeClient` with direct `Google.Cloud.Firestore`, `Google.Cloud.PubSub.V1`, `Google.Cloud.Storage.V1`, and `Google.Cloud.SecretManager.V1`.
2. Switch each Terraform module to `deployment_topology = "resources_only"` and apply so sidecar specs are retired without recreating Firestore, Pub/Sub, GCS, or audit sink resources.
3. Validate locally with `make fmt-check`, `make lint`, `make test-unit`, and `make test-integration`.

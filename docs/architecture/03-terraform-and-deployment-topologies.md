# Terraform Module Architecture & GCP Deployment Topologies

## 1. Design Goals

Every Tier-1 migration bridge ships with a drop-in, composable **Terraform module** published under `terraform/modules/<bridge-slug>` so adopters can reference modules directly via Git subpath without cloning the entire repository:

```hcl
module "dynamodb_bridge" {
  source = "github.com/mdhedley/cloud-migration-bridges//terraform/modules/aws-dynamodb?ref=v0.5.0"

  project_id          = var.project_id
  region              = var.region
  backend_profile     = "firestore-native"     # or "cloud-spanner" | "cloud-bigtable"
  deployment_topology = "sidecar_spec"         # or "cloud_run_internal" | "resources_only"
  workload_sa_email   = google_service_account.orders_app.email

  tables = {
    "Orders" = {
      partition_key = { name = "pk", type = "S" }
      sort_key      = { name = "sk", type = "S" }
      ttl_attribute = "expires_at"
      gsis = [
        { name = "ByCustomer", partition_key = "customer_id", sort_key = "created_at" }
      ]
    }
  }
}
```

---

## 2. Three Composable Terraform Layers Per Bridge

To prevent monolithic Terraform modules that clash with enterprise platform teams' existing GKE or Cloud Run pipelines, each bridge module is decomposed into three clean sub-concerns:

```mermaid
flowchart TB
    subgraph Module["terraform/modules/<bridge-slug>"]
        L1["1. Backing GCP Resources Submodule\n(Firestore / Spanner / Bigtable / PubSub / GCS / KMS)\n+ Indexes, DLQs, TTLs"]
        L2["2. Least-Privilege IAM Submodule\n(Binds Workload Identity SA to exact\ntable / topic / bucket / key ARNs)"]
        L3A["3a. Sidecar Spec Renderer (Default)\nOutputs Cloud Run v2 container block,\nGKE Pod sidecar YAML/HCL, & App Env Map"]
        L3B["3b. Standalone VPC-Internal Cloud Run\nDeploys regional internal-only Cloud Run\nbridge + Direct VPC Egress + Autoscaling"]
    end

    L1 --> L2
    L2 --> L3A
    L2 --> L3B
```

---

## 3. Supported Deployment Topologies

### 3.1 Topology A: Cloud Run Multi-Container Sidecar (`sidecar_cloud_run` — Default for Serverless)

Cloud Run (Gen 2 execution environment) natively supports **multi-container deployments** sharing `127.0.0.1` network namespace and startup health-check ordering (`depends_on` + TCP/HTTP startup probes).

- **How It Works:**
  - Container 1 (`bridge-<slug>`): Listens on `127.0.0.1:<bridge_port>` (not exposed as the Cloud Run ingress port!). Exposes `/healthz/ready` so Cloud Run guarantees the bridge sidecar is ready *before* starting the application container.
  - Container 2 (`app`): Ingress container listening on `$PORT` (`8080`), configured with `AWS_ENDPOINT_URL_<SERVICE>=http://127.0.0.1:<bridge_port>` or Azure localhost connection strings emitted by `module.<bridge>.app_env_vars`.
- **Security:** Bound exclusively to `127.0.0.1`. Shares the Cloud Run service's dedicated GCP Service Account (1:1 least-privilege isolation).
- **Scaling:** Scales from `0 → N` instances in lockstep with application traffic—zero separate proxy fleet to right-size!
- **Critical Cloud Run CPU Setting for Stateful/Streaming Bridges:**
  When using bridges that maintain background Pub/Sub `StreamingPull` connections or visibility-timeout heartbeats (`aws-sqs-sns`, `azure-servicebus-queues`, `aws-kinesis`, `azure-eventhubs`), the Terraform module automatically sets `cpu_idle = false` (instance-based CPU allocation) or recommends worker-pool mode so background lease renewals are never throttled between inbound HTTP requests.

### 3.2 Topology B: GKE Pod Sidecar (`sidecar_gke` — Default for Kubernetes)

For workloads migrating from Amazon EKS or Azure AKS onto **GKE Autopilot or Standard**:

- **How It Works:**
  - Uses Kubernetes **Native Sidecar Containers** (`initContainers` with `restartPolicy: Always`, GA in Kubernetes 1.29+), ensuring the bridge starts *before* the main application container and terminates *after* the main application drains on `SIGTERM`!
  - Uses **GKE Workload Identity Federation for GKE** (`iam.gke.io/gcp-service-account`), mapping the Kubernetes `ServiceAccount` directly to the GCP IAM Service Account provisioned by Layer 2 without mounting JSON key files.
- **Resource Footprint:** Default sidecar requests `50m` CPU / `64Mi` memory (bursting as needed), adding negligible Autopilot pod cost while eliminating cross-zone ClusterIP data-transfer charges!

### 3.3 Topology C: Standalone VPC-Internal Cloud Run Service (`cloud_run_internal` — Shared / VM Option)

When migrating Compute Engine VMs, batch jobs, or appliances where injecting a sidecar container is impractical:

- **How It Works:**
  - Provisions a regional **Cloud Run v2 service** configured with `ingress = "INGRESS_TRAFFIC_INTERNAL_ONLY"` (and optional **Internal Application Load Balancer** or **Private Service Connect** service attachment for cross-VPC Shared VPC architectures).
  - Callers inside the VPC set `AWS_ENDPOINT_URL_<SERVICE>=https://<internal-bridge-url>` (or `http://` behind an internal regional proxy).
- **Identity & Audit Enforcement on Standalone Gateways:**
  - Terraform enforces `auth_mode = "FEDERATED_PRINCIPAL"` or `"VERIFIED_HMAC_MAPPING"` by default whenever `deployment_topology = "cloud_run_internal"` (`"WORKLOAD_PASSTHROUGH"` is restricted to `127.0.0.1` sidecars!), ensuring every caller hitting the shared VPC gateway is cryptographically verified and individually attributed in GCP Cloud Audit Logs (see [`06-identity-and-audit-architecture.md`](06-identity-and-audit-architecture.md)).
  - Note on **AMQP 1.0** (`azure-servicebus-queues`, `azure-eventhubs`): Cloud Run ingress supports HTTP/1.1, HTTP/2, gRPC, and **WebSockets**—not raw TCP `5672`. When deployed in `cloud_run_internal` topology, Terraform automatically configures the exported Azure connection string with `TransportType=AmqpWebSockets` (`ws://` / `wss://`), which official `.NET`, `Java`, `Python`, and `JS` Azure SDKs support natively! (For raw TCP `5672` standalone gateways, a `gke_internal_nlb` profile is also documented).

---

## 4. Standardized Terraform Module Interface Contract

Every module under `terraform/modules/<bridge-slug>` adheres to a uniform input/output contract so platform teams can compose multiple bridges predictably:

### 4.1 Common Input Variables (`variables.tf`)

| Variable | Type | Default | Description |
|---|---|---|---|
| `project_id` | `string` | *(required)* | Target GCP Project ID hosting backing resources. |
| `region` | `string` | *(required)* | Primary GCP region (e.g., `us-central1`). |
| `name_prefix` | `string` | `"bridge"` | Resource naming prefix for multi-environment isolation. |
| `deployment_topology` | `string` | `"sidecar_spec"` | `"sidecar_spec"` (emits Cloud Run / GKE sidecar definitions), `"cloud_run_internal"` (deploys standalone internal service), or `"resources_only"` (Stage 2/3 SDK mode!). |
| `auth_mode` | `string` | `"FEDERATED_PRINCIPAL"` | `"FEDERATED_PRINCIPAL"` (Entra/OIDC JWT + AWS STS SigV4 verification -> GCP WIF), `"VERIFIED_HMAC_MAPPING"`, or `"WORKLOAD_PASSTHROUGH"` (`127.0.0.1` workers only). |
| `workforce_identity_pool_id` | `string` | `null` | GCP Workforce / Workload Identity Pool ID for `FEDERATED_PRINCIPAL` token exchange & `principalSubject` audit logging. |
| `audit_profile` | `string` | `"mutations_and_denials"` | `"compliance_strict"` (`DATA_READ`+`DATA_WRITE` + locked audit bucket), `"mutations_and_denials"`, or `"minimal"`. |
| `backend_profile` | `string` | *(bridge default)* | Selects pluggable GCP target profile (e.g., `"firestore-native"`, `"cloud-spanner"`, `"cloud-bigtable"`). |
| `schema_mode` | `string` | `"BILINGUAL_NATIVE"` | `"BILINGUAL_NATIVE"` or `"STRICT_ENVELOPE"`. |
| `auto_provision_dev` | `bool` | `false` | Enables `AUTO_PROVISION_DEV=true` for non-production environments. |
| `workload_sa_email` | `string` | `null` | Existing workload GCP Service Account email to grant least-privilege IAM roles on provisioned backing resources. |
| `bridge_image_tag` | `string` | `"v0.5.0"` | Pinned immutable container tag/digest from Artifact Registry / GHCR. |
| `vpc_network_id` | `string` | `null` | Required when `deployment_topology = "cloud_run_internal"`. |
| `labels` | `map(string)` | `{}` | GCP resource labels applied to all managed resources for FinOps cost attribution. |

### 4.2 Common Output Values (`outputs.tf`)

| Output | Type | Description |
|---|---|---|
| `app_env_vars` | `map(string)` | Exact drop-in environment variables (`AWS_ENDPOINT_URL_*`, dummy SDK keys, or Azure connection strings) to merge directly into the application container! |
| `cloud_run_sidecar_container` | `object(...)` | Ready-to-splat `containers` block for `google_cloud_run_v2_service` including startup probe, loopback port, and bridge config env vars. |
| `k8s_native_sidecar_spec` | `object(...)` | Kubernetes native `initContainers` (`restartPolicy: Always`) map compatible with `kubernetes_deployment_v1` or Helm values. |
| `internal_service_uri` | `string` | Internal URL when `deployment_topology = "cloud_run_internal"` (`null` otherwise). |
| `stage2_sdk_config` | `object(...)` | Structured configuration object/JSON for seamless cutover to Stage 2 (`deployment_topology = "resources_only"`) with zero infrastructure recreation! |
| `gcp_resource_ids` | `map(string)` | Map of provisioned native GCP resource IDs/ARNs (Spanner DB, Firestore DB, Pub/Sub topics, GCS buckets). |

> **Zero-Downtime Stage 1 → Stage 2 Terraform Evolution:**
> Notice `deployment_topology = "resources_only"`! When an application upgrades from Stage 1 (sidecar) to Stage 2 (in-process wrapper SDK) or Stage 3 (native GCP SDK), the team simply changes `deployment_topology` from `"sidecar_spec"` to `"resources_only"` in Terraform. All backing Firestore/Spanner tables, Pub/Sub topics, GCS buckets, and Workload Identity IAM bindings remain **100% untouched in Terraform state** while the sidecar container is cleanly retired!

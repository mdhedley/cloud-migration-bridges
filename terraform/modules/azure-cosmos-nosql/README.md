# Azure Cosmos DB NoSQL & Table Storage Bridge (`terraform/modules/azure-cosmos-nosql`)

Composable Terraform module wrapping [`../_shared`](../_shared/README.md) for the Azure Cosmos DB NoSQL and Azure Table Storage migration bridge. Provisions Cloud Firestore Native (default `firestore-native`), Cloud Spanner (`cloud-spanner`), or Cloud Bigtable (`cloud-bigtable`) backing resources with exact collection naming, least-privilege IAM bindings, and Stage 1 / Stage 2 bridge wiring on canonical HTTP port **`:8082`** (overridable via `listen_port`) using container image `ghcr.io/mdhedley/cloud-migration-bridges/azure-cosmos-nosql:v0.5.1` (default `auth_mode = "FEDERATED_PRINCIPAL"`, `schema_mode = "BILINGUAL_NATIVE"`).

See [`../_shared/README.md`](../_shared/README.md), the [modules index](../README.md), [`docs/architecture/03-terraform-and-deployment-topologies.md`](../../../docs/architecture/03-terraform-and-deployment-topologies.md), [`docs/architecture/06-identity-and-audit-architecture.md`](../../../docs/architecture/06-identity-and-audit-architecture.md), and the [Azure Cosmos DB NoSQL bridge specification](../../../docs/specs/tier-1/02-azure-cosmos-nosql.md).

## Requirements

| Name | Version |
|---|---|
| Terraform | `>= 1.9.0` |
| `hashicorp/google` | `>= 6.0.0, < 9.0.0` |

## Usage

```hcl
module "azure_cosmos_nosql" {
  source = "github.com/mdhedley/cloud-migration-bridges//terraform/modules/azure-cosmos-nosql?ref=v0.5.1"

  project_id                = "my-gcp-project"
  region                    = "us-central1"
  name_prefix               = "shop"
  deployment_topology       = "sidecar_spec"
  auth_mode                 = "FEDERATED_PRINCIPAL"
  backend_profile           = "firestore-native"
  create_firestore_database = true
  workload_sa_email         = "app@my-gcp-project.iam.gserviceaccount.com"

  databases = {
    shop = {
      orders = {
        partition_key_paths = ["/pk"]
        default_ttl         = 3600
        composite_indexes = [
          {
            fields = [
              { field_path = "pk", order = "ASCENDING" },
              { field_path = "total", order = "DESCENDING" },
            ]
          }
        ]
      }
    }
  }

  tables = ["vectable"]
}
```

### Deployment Topologies

- **`sidecar_spec`** *(default)*: Emits `cloud_run_sidecar_container`, `k8s_native_sidecar_spec`, `app_container_depends_on`, and `k8s_termination_grace_period_seconds` bound to loopback `127.0.0.1:8082` (or `127.0.0.1:<listen_port>`).
- **`cloud_run_internal`**: Deploys an internal-only Cloud Run v2 service (`INGRESS_TRAFFIC_INTERNAL_ONLY`) with Direct VPC Egress (`vpc_network_id` is required, and `auth_mode = "WORKLOAD_PASSTHROUGH"` is strictly rejected).
- **`resources_only`**: Retires Stage 1 proxy compute for Stage 2/3 native migration, outputting `stage2_sdk_config` and native `app_env_vars` without tearing down backing databases, indexes, or audit sinks.

## Architecture & Resources Provisioned

- **Cloud Firestore Native (`backend_profile = "firestore-native"`, default)**: Optionally provisions `google_firestore_database.this` (when `create_firestore_database = true`), `_bridge_expire_at` TTL field policies (`google_firestore_field.ttl`), and composite indexes (`google_firestore_index.composite`) targeting exact Cosmos container names and Azure Table names (never `db__` prefixed), plus `roles/datastore.user` (`google_project_iam_member.firestore_user`) scoped by an IAM CEL condition to `projects/${var.project_id}/databases/${var.firestore_database_id}` when `workload_sa_email` is set.
- **Cloud Spanner (`backend_profile = "cloud-spanner"`)**: When `databases` or `tables` are non-empty, provisions `google_spanner_instance.this` (`${name_prefix}-cosmos`), `google_spanner_database.this` (`cosmos-nosql` with `bridge_documents` table DDL), and `roles/spanner.databaseUser` (`google_spanner_database_iam_member.spanner_user`).
- **Cloud Bigtable (`backend_profile = "cloud-bigtable"`)**: When `databases` or `tables` are non-empty, provisions `google_bigtable_instance.this` (`${name_prefix}-cosmos` with cluster `${name_prefix}-cosmos-c1` in `coalesce(bigtable_zone, "${region}-b")`), `google_bigtable_table.this` (`bridge_kv` with column family `d`), and table-scoped `roles/bigtable.user` (`google_bigtable_table_iam_member.bigtable_user`).
- **Application & Bridge Environment Wiring**: Exposes `COSMOS_ENDPOINT` (`http://127.0.0.1:8082` or `internal_service_uri`) and `AZURE_STORAGE_TABLE_ENDPOINT` (`<endpoint>/bridge`) in `app_env_vars`. Note that although `locals.tf` builds an internal `runtime_backend_profile` map, `module.shared` merges `bridge_base_env` last, so `bridge_env_vars["BACKEND_PROFILE"]` resolves to `var.backend_profile` (`"firestore-native"`, `"cloud-spanner"`, or `"cloud-bigtable"`), alongside `LARGE_ITEM_OVERFLOW_MODE`, `FIRESTORE_DATABASE_ID`, and optional `BRIDGE_COSMOS_CATALOG_JSON`, `SPANNER_*`, or `BIGTABLE_*` variables.
- **Empty Plan by Default**: With `databases = {}`, `tables = []`, and `create_firestore_database = false`, zero database/table DDL resources are created.
- **Shared Base Composition (`module.shared`)**: Delegates Cloud Run sidecar / internal service generation, immutable Cloud Logging audit buckets/sinks (`enable_immutable_audit_sink = true` and `audit_profile != "minimal"`), Data Access audit config, OIDC audience/DirectPath settings, and `stage2_sdk_config` to [`../_shared`](../_shared/README.md).

## Inputs

| Name | Description | Type | Default | Required |
|---|---|---|---|---|
| `project_id` | Target GCP Project ID hosting backing resources, audit sinks, IAM bindings, and optional internal Cloud Run services. | `string` | — | yes |
| `region` | Primary GCP region (for example, us-central1) for regional Cloud Run services and backing resources. | `string` | — | yes |
| `name_prefix` | Naming prefix applied to managed resources for multi-environment isolation. | `string` | `"bridge"` | no |
| `deployment_topology` | Bridge deployment topology: sidecar_spec, cloud_run_internal, or resources_only. | `string` | `"sidecar_spec"` | no |
| `auth_mode` | 3-mode cryptographic caller identity: FEDERATED_PRINCIPAL, VERIFIED_HMAC_MAPPING, or WORKLOAD_PASSTHROUGH. | `string` | `"FEDERATED_PRINCIPAL"` | no |
| `workforce_identity_pool_id` | Optional GCP Workforce Identity Pool ID for FEDERATED_PRINCIPAL principalSubject attribution. | `string` | `null` | no |
| `oidc_jwks_uri` | Optional upstream IdP HTTPS OIDC JWKS URI. | `string` | `null` | no |
| `oidc_issuer` | Optional expected HTTPS OIDC issuer (iss) URL. | `string` | `null` | no |
| `sts_session_kms_key_id` | Optional Cloud KMS CryptoKey resource ID used to seal stateless session keys. | `string` | `null` | no |
| `audit_profile` | Cloud Audit Logs & Layer 4 bridge.audit.v1 profile: mutations_and_denials, compliance_strict, or minimal. | `string` | `"mutations_and_denials"` | no |
| `immutable_audit_retention_days` | Retention period in days (1-3650) for the Cloud Logging audit bucket. | `number` | `365` | no |
| `backend_profile` | Backing GCP database profile: firestore-native, cloud-spanner, or cloud-bigtable. | `string` | `"firestore-native"` | no |
| `schema_mode` | Data representation mode: BILINGUAL_NATIVE or STRICT_ENVELOPE. | `string` | `"BILINGUAL_NATIVE"` | no |
| `auto_provision_dev` | Enables AUTO_PROVISION_DEV=true for non-production/emulator environments. | `bool` | `false` | no |
| `workload_sa_email` | Optional existing workload GCP Service Account email granted least-privilege IAM bindings. | `string` | `null` | no |
| `bridge_image_tag` | Pinned immutable OCI image tag or sha256 digest for the distroless azure-cosmos-nosql container. | `string` | `"v0.5.1"` | no |
| `vpc_network_id` | VPC network resource ID required when deployment_topology is cloud_run_internal. | `string` | `null` | no |
| `labels` | User GCP resource labels applied to managed resources. | `map(string)` | `{}` | no |
| `databases` | Optional map of Cosmos DB SQL databases and their containers: { db_name = { container_name = { partition_key_paths = ["/pk"], default_ttl = null, composite_indexes = [] } } }. | `map(map(object({ partition_key_paths = optional(list(string), ["/pk"]), default_ttl = optional(number, null), composite_indexes = optional(list(object({ fields = list(object({ field_path = string, order = optional(string, "ASCENDING") })) })), []) })))` | `{}` | no |
| `tables` | Optional list of Azure Table Storage table names to pre-create and grant TTL/IAM bindings for. | `list(string)` | `[]` | no |
| `large_item_overflow_mode` | Overflow handling for Cosmos items in (1 MiB, 2 MiB]: AUTO_CHUNK or REJECT_413. | `string` | `"AUTO_CHUNK"` | no |
| `firestore_database_id` | Target Cloud Firestore database ID (default "(default)"). | `string` | `"(default)"` | no |
| `create_firestore_database` | Whether to provision a Cloud Firestore Native database when backend_profile is firestore-native. | `bool` | `false` | no |
| `spanner_processing_units` | Cloud Spanner processing units when backend_profile is cloud-spanner and databases/tables are declared. | `number` | `100` | no |
| `bigtable_num_nodes` | Cloud Bigtable cluster node count when backend_profile is cloud-bigtable and databases/tables are declared. | `number` | `1` | no |
| `bigtable_zone` | Optional Cloud Bigtable zone override (defaults to <region>-b when null). | `string` | `null` | no |
| `listen_port` | Optional override for bridge HTTP listen port (defaults to canonical port 8082 in _shared). | `number` | `null` | no |
| `enable_immutable_audit_sink` | When true and audit_profile != minimal, provisions immutable Cloud Logging audit bucket and sink. | `bool` | `true` | no |
| `allow_destructive_dev` | Enables ALLOW_DESTRUCTIVE_DEV=true for ephemeral dev/emulator teardown. | `bool` | `false` | no |
| `audit_log_raw_keys` | When true, emits raw keys instead of salted SHA-256 keyHash in audit logs. | `bool` | `false` | no |
| `audit_read_sample_rate` | Sampling rate in [0.0, 1.0] for Layer 4 audit read logs. | `number` | `0` | no |
| `audit_config_services` | Optional list of GCP API service names for Data Access Audit Logs. | `list(string)` | `[]` | no |
| `oidc_audiences` | Optional list of accepted OIDC aud claim values. | `list(string)` | `[]` | no |
| `direct_path_enabled` | When true, enables gRPC DirectPath-xDS transport. | `bool` | `false` | no |

## Outputs

| Name | Description |
|---|---|
| `app_env_vars` | Application runtime environment variables (COSMOS_ENDPOINT, AZURE_STORAGE_TABLE_ENDPOINT, or Stage 2 native config). |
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

## Testing

Run the hermetic mock-provider `terraform test` suite against an isolated temporary copy so `.terraform/` and `.terraform.lock.hcl` do not pollute the repository working tree:

```bash
terraform fmt -check -recursive -diff terraform/
TMP_TF="$(mktemp -d)" && trap 'rm -rf "$TMP_TF"' EXIT
cp -R terraform/modules "$TMP_TF/modules"
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/azure-cosmos-nosql" init -backend=false -input=false -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/azure-cosmos-nosql" validate -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/azure-cosmos-nosql" test -no-color
```

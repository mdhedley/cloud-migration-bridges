# AWS DynamoDB Bridge Terraform Module (`terraform/modules/aws-dynamodb`)

Provisions GCP backing NoSQL infrastructure (**Cloud Firestore Enterprise** by default, **Cloud Spanner**, or **Cloud Bigtable**), least-privilege database IAM, Data Access Audit Logs, Layer 4 immutable audit sinks, and Stage 1/2/3 wiring for the `aws-dynamodb` migration bridge (`ghcr.io/mdhedley/cloud-migration-bridges/aws-dynamodb:v0.5.1`, default HTTP port `:8081`). Emits `AWS_ENDPOINT_URL_DYNAMODB`, `AWS_ENDPOINT_URL_DYNAMODB_STREAMS`, and `AWS_ENDPOINT_URL_STS` in `app_env_vars`.

See [`../_shared/README.md`](../_shared/README.md) for base module invariants, [`../../../docs/specs/tier-1/01-aws-dynamodb.md`](../../../docs/specs/tier-1/01-aws-dynamodb.md) for the service specification, [`../../../docs/architecture/03-terraform-and-deployment-topologies.md`](../../../docs/architecture/03-terraform-and-deployment-topologies.md) and [`../../../docs/architecture/06-identity-and-audit-architecture.md`](../../../docs/architecture/06-identity-and-audit-architecture.md) for deployment and security architecture, [`../../../examples/quickstart-dynamodb/README.md`](../../../examples/quickstart-dynamodb/README.md) for a runnable quickstart, or return to the [modules index](../README.md).

## Requirements

| Name | Version |
|---|---|
| `terraform` | `>= 1.9.0` |
| `google` (`hashicorp/google`) | `>= 6.0.0, < 9.0.0` |

## Usage

```hcl
module "orders_ddb" {
  source = "github.com/mdhedley/cloud-migration-bridges//terraform/modules/aws-dynamodb?ref=v0.5.1"

  project_id                = "my-gcp-project"
  region                    = "us-central1"
  name_prefix               = "orders"
  deployment_topology       = "sidecar_spec"
  auth_mode                 = "FEDERATED_PRINCIPAL"
  backend_profile           = "firestore-native"
  firestore_database_id     = "orders-db"
  create_firestore_database = true
  workload_sa_email         = "orders-sa@my-gcp-project.iam.gserviceaccount.com"

  tables = [
    {
      name           = "Orders"
      hash_key       = "PK"
      range_key      = "SK"
      ttl_attribute  = "ttl"
      stream_enabled = true
      global_secondary_indexes = [
        {
          name      = "GSI1"
          hash_key  = "GSI1PK"
          range_key = "GSI1SK"
        }
      ]
    }
  ]
}
```

> **Note:** Only `project_id` and `region` are required. For local monorepo composition, set `source = "./terraform/modules/aws-dynamodb"`. Three `deployment_topology` modes are supported via `../_shared`: `sidecar_spec` *(default, binds `127.0.0.1:8081`)*, `cloud_run_internal` *(provisions an internal VPC Cloud Run service; requires `vpc_network_id` and forbids `auth_mode = "WORKLOAD_PASSTHROUGH"`)*, and `resources_only` *(Stage 2/3 sidecar retirement)*.

## Architecture & Resources Provisioned

- **Backend Profiles (`backend_profile`)**:
  - `firestore-native` *(default)*: Maps to runtime `FIRESTORE_ENTERPRISE` and audits `firestore.googleapis.com`. Optionally creates `google_firestore_database.this` (`FIRESTORE_NATIVE`, `OPTIMISTIC` concurrency, PITR enabled) when `create_firestore_database = true`, plus `google_firestore_index.gsi` for each GSI and `google_firestore_field.ttl` for tables with `ttl_attribute`.
  - `cloud-spanner`: Maps to runtime `SPANNER` and audits `spanner.googleapis.com`. Provisions `google_spanner_instance.this` and `google_spanner_database.this` with the `bridge_documents` DDL schema.
  - `cloud-bigtable`: Maps to runtime `BIGTABLE` and audits `bigtable.googleapis.com`. Provisions `google_bigtable_instance.this` (SSD cluster) and `google_bigtable_table.this` (`bridge_kv` with column family `d`).
- **Least-Privilege Database IAM (when `workload_sa_email` is set)**:
  - `firestore-native`: `google_project_iam_member.firestore_user` (`roles/datastore.user`) scoped by CEL IAM condition to `var.firestore_database_id`.
  - `cloud-spanner`: `google_spanner_database_iam_member.spanner_user` (`roles/spanner.databaseUser`).
  - `cloud-bigtable`: `google_bigtable_table_iam_member.bigtable_user` (`roles/bigtable.user`).
- **Shared Foundation (`module.shared` -> `../_shared`)**: Emits `cloud_run_sidecar_container`, `k8s_native_sidecar_spec`, `app_env_vars`, `stage2_sdk_config`, and lifecycle helpers; conditionally provisions the internal Cloud Run service (`cloud_run_internal`), Layer 4 Cloud Logging audit bucket and sink, Data Access audit configs, and STS Cloud KMS IAM.

## Inputs

| Name | Description | Type | Default | Required |
|---|---|---|---|---|
| `project_id` | Target GCP Project ID hosting backing resources, audit sinks, IAM bindings, and optional internal Cloud Run services. | `string` | `n/a` | yes |
| `region` | Primary GCP region (for example, us-central1) for regional Cloud Run services and backing resources. | `string` | `n/a` | yes |
| `name_prefix` | Naming prefix applied to managed resources for multi-environment isolation. | `string` | `"bridge"` | no |
| `deployment_topology` | Bridge deployment topology: sidecar_spec, cloud_run_internal, or resources_only. | `string` | `"sidecar_spec"` | no |
| `auth_mode` | 3-mode cryptographic caller identity: FEDERATED_PRINCIPAL, VERIFIED_HMAC_MAPPING, or WORKLOAD_PASSTHROUGH. | `string` | `"FEDERATED_PRINCIPAL"` | no |
| `workforce_identity_pool_id` | Optional GCP Workforce Identity Pool ID for FEDERATED_PRINCIPAL RFC 8693 token exchange. | `string` | `null` | no |
| `oidc_jwks_uri` | Optional upstream IdP HTTPS OIDC JWKS URI. | `string` | `null` | no |
| `oidc_issuer` | Optional expected HTTPS OIDC issuer URL. | `string` | `null` | no |
| `sts_session_kms_key_id` | Optional Cloud KMS CryptoKey resource ID used to AEAD-seal stateless AWS STS X-Amz-Security-Token envelopes. | `string` | `null` | no |
| `audit_profile` | Cloud Audit Logs & Layer 4 profile: mutations_and_denials, compliance_strict, or minimal. | `string` | `"mutations_and_denials"` | no |
| `immutable_audit_retention_days` | Retention period in days (1-3650) for the Cloud Logging audit bucket. | `number` | `365` | no |
| `backend_profile` | Target GCP NoSQL profile: firestore-native (default), cloud-spanner, or cloud-bigtable. | `string` | `"firestore-native"` | no |
| `schema_mode` | Data representation mode: BILINGUAL_NATIVE (default) or STRICT_ENVELOPE. | `string` | `"BILINGUAL_NATIVE"` | no |
| `auto_provision_dev` | Enables AUTO_PROVISION_DEV=true for ephemeral dev/emulator environments. Must remain false in production. | `bool` | `false` | no |
| `workload_sa_email` | Optional existing workload GCP Service Account email granted least-privilege database IAM. | `string` | `null` | no |
| `bridge_image_tag` | Pinned immutable OCI image tag or sha256 digest (floating 'latest' rejected). | `string` | `"v0.5.1"` | no |
| `vpc_network_id` | VPC network resource ID required when deployment_topology == "cloud_run_internal". | `string` | `null` | no |
| `labels` | User GCP resource labels applied to all managed resources. | `map(string)` | `{}` | no |
| `tables` | Declarative DynamoDB table definitions provisioned into backing collections/indexes/tables and wired to BRIDGE_DDB_TABLES_JSON. | `list(object({ name = string, hash_key = string, hash_key_type = optional(string, "S"), range_key = optional(string), range_key_type = optional(string, "S"), ttl_attribute = optional(string), stream_enabled = optional(bool, false), global_secondary_indexes = optional(list(object({ name = string, hash_key = string, hash_key_type = optional(string, "S"), range_key = optional(string), range_key_type = optional(string, "S"), projection_type = optional(string, "ALL") })), []) }))` | `[]` | no |
| `firestore_database_id` | Target Cloud Firestore Enterprise database ID when backend_profile == "firestore-native". | `string` | `"(default)"` | no |
| `create_firestore_database` | When true, creates google_firestore_database for firestore_database_id. | `bool` | `false` | no |
| `spanner_processing_units` | Cloud Spanner processing units when backend_profile == "cloud-spanner" (min 100). | `number` | `100` | no |
| `bigtable_num_nodes` | Cloud Bigtable cluster node count when backend_profile == "cloud-bigtable". | `number` | `1` | no |
| `bigtable_zone` | Optional GCP compute zone for the Cloud Bigtable cluster (defaults to `<region>-a`). | `string` | `null` | no |
| `hash_prefix_buckets` | Enables xxhash32(PK)%256 shard bucketing prefixing for monotonic PK hotspot mitigation. | `bool` | `false` | no |
| `listen_port` | Optional bridge HTTP listen port override (defaults to canonical port 8081). | `number` | `null` | no |
| `enable_immutable_audit_sink` | When true and audit_profile != "minimal", provisions the Cloud Logging audit bucket and sink. | `bool` | `true` | no |
| `allow_destructive_dev` | Enables ALLOW_DESTRUCTIVE_DEV=true when auto_provision_dev = true. | `bool` | `false` | no |

## Outputs

| Name | Description |
|---|---|
| `app_env_vars` | Application runtime environment variables for AWS DynamoDB, Streams, and STS endpoints. |
| `cloud_run_sidecar_container` | Cloud Run v2 multi-container sidecar specification (null unless deployment_topology == "sidecar_spec"). |
| `k8s_native_sidecar_spec` | Hardened GKE 1.29+ native sidecar initContainer specification (null unless deployment_topology == "sidecar_spec"). |
| `internal_service_uri` | Deterministic internal Cloud Run service URI (null unless deployment_topology == "cloud_run_internal"). |
| `stage2_sdk_config` | Stage 2 SDK configuration map for in-process zero-downtime migration. |
| `gcp_resource_ids` | Merged backing GCP database, Cloud Run, and audit bucket/sink resource IDs. |
| `app_container_depends_on` | Cloud Run v2 app container depends_on list referencing the bridge sidecar container name in sidecar_spec topology, else empty list. |
| `k8s_termination_grace_period_seconds` | Recommended Kubernetes Pod terminationGracePeriodSeconds for GKE 1.29+ native sidecar pods in sidecar_spec topology, else null. |

## Testing

The module test suite (`tests/module.tftest.hcl`) uses Terraform's mock provider and runs with `$0` GCP spend and zero cloud credentials:

```bash
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir=terraform/modules/aws-dynamodb init -backend=false -input=false -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir=terraform/modules/aws-dynamodb validate -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir=terraform/modules/aws-dynamodb test -no-color
```

If running directly inside a repository checkout, remove `terraform/modules/aws-dynamodb/.terraform/` and `terraform/modules/aws-dynamodb/.terraform.lock.hcl` afterward (or run `make test-unit`, which executes in an isolated temporary copy).

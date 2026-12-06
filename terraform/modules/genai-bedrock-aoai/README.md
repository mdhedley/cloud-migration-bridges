# `genai-bedrock-aoai` Terraform Module

Composable Terraform module for the unified `genai-bedrock-aoai` bridge (`ghcr.io/mdhedley/cloud-migration-bridges/genai-bedrock-aoai:v0.5.0`, configurable via `bridge_image_registry` and `bridge_image_tag`). It provisions optional Google Cloud Model Armor templates, least-privilege Vertex AI and Model Armor IAM bindings, Data Access Audit Logs, and Stage 1 / Stage 2 application wiring.

- **Source APIs Emulated:** AWS Bedrock Runtime (`Converse`, `ConverseStream`, `InvokeModel`, `InvokeModelWithResponseStream`, `ApplyGuardrail`), optional embedded AWS STS (`AssumeRole`, `AssumeRoleWithWebIdentity` when `enable_sts_broker = true`), and Azure OpenAI (Chat Completions, Responses, Embeddings).
- **GCP Target Services:** Vertex AI (`aiplatform.googleapis.com` — Gemini and Model Garden) and Google Cloud Model Armor (`modelarmor.googleapis.com`).
- **Default Port:** HTTP `:8092` (overridable via `listen_port`).

## Requirements

| Name | Version |
|---|---|
| terraform | `>= 1.9.0` |
| google (`hashicorp/google`) | `>= 6.0.0, < 9.0.0` |

## Deployment Topologies & Safety Defaults

This module composes [`../_shared`](../_shared/README.md) and supports three `deployment_topology` modes:

- `sidecar_spec` *(default)*: Emits `cloud_run_sidecar_container` and `k8s_native_sidecar_spec` bound strictly to `127.0.0.1:8092`, and populates `AWS_ENDPOINT_URL_BEDROCK_RUNTIME`, `AWS_ENDPOINT_URL_STS` (when `enable_sts_broker = true`), and `AZURE_OPENAI_ENDPOINT` in `app_env_vars`.
- `cloud_run_internal`: Provisions a VPC-internal Cloud Run v2 service (`INGRESS_TRAFFIC_INTERNAL_ONLY`) with Direct VPC Egress (`vpc_network_id` is required). Combining `cloud_run_internal` with `auth_mode = "WORKLOAD_PASSTHROUGH"` is strictly rejected at `plan` time.
- `resources_only`: Retires Stage 1 proxy compute for Stage 2/3 migration, emitting `stage2_sdk_config` and `GCP_PROJECT_ID`/`GCP_REGION` in `app_env_vars` while preserving Model Armor templates, audit sinks, and IAM bindings.

> **Cloud Run Multi-Container Note:** In Cloud Run v2 multi-container services, only the ingress application container declares a `ports {}` block; the bridge sidecar omits `ports {}` and the application container declares `depends_on = module.genai_bridge.app_container_depends_on` (referencing `cloud_run_sidecar_container.name`).

### Module-Specific Invariants

- **Least-Privilege IAM:** Grants only `roles/aiplatform.user` and `roles/modelarmor.user` to `workload_sa_email` and `workforce_principal_set` (never `roles/aiplatform.admin` or `roles/modelarmor.admin`).
- **Model Armor Guardrails:** When `create_model_armor_template = true`, configures `INSPECT_AND_BLOCK` with prompt-injection/jailbreak filtering (`pi_jailbreak_confidence_level`), Responsible AI harm filtering (`rai_harm_threshold`), malicious URI filtering, and optional Sensitive Data Protection (`enable_sdp_basic_filter`). Enabling `model_armor_scan_output = true` also screens generated responses via `:sanitizeModelResponse`.
- **Model Routing & Quota Resilience:** `model_routing_map` maps source Bedrock model IDs and Azure OpenAI deployment names to Vertex AI model IDs or Model Garden publisher resource paths, while `vertex_fallback_locations` configures ordered fallback locations retried on HTTP `429` DSQ exhaustion.

## Usage

When referencing this module from a local checkout, replace the Git `source` below with a relative path such as `./terraform/modules/genai-bedrock-aoai`.

### 1. Loopback Sidecar with Model Armor & Fallback Locations (`sidecar_spec`)

```hcl
module "genai_bridge" {
  source = "github.com/mdhedley/cloud-migration-bridges//terraform/modules/genai-bedrock-aoai?ref=v0.5.0"

  project_id          = "my-gcp-project"
  region              = "us-central1"
  name_prefix         = "genai"
  deployment_topology = "sidecar_spec"
  auth_mode           = "FEDERATED_PRINCIPAL"
  workload_sa_email   = "app@my-gcp-project.iam.gserviceaccount.com"

  create_model_armor_template = true
  model_armor_template_id     = "genai-guardrail"
  model_armor_scan_output     = true
  enable_sdp_basic_filter     = true
  vertex_fallback_locations   = ["us-east5", "global"]
  model_routing_map = {
    "amazon.nova-lite-v1:0" = "gemini-2.5-flash"
  }
}
```

### 2. VPC-Internal Cloud Run Gateway (`cloud_run_internal`)

```hcl
module "genai_bridge_internal" {
  source = "github.com/mdhedley/cloud-migration-bridges//terraform/modules/genai-bedrock-aoai?ref=v0.5.0"

  project_id          = "my-gcp-project"
  region              = "us-central1"
  name_prefix         = "genai"
  deployment_topology = "cloud_run_internal"
  auth_mode           = "FEDERATED_PRINCIPAL"
  vpc_network_id      = "projects/my-gcp-project/global/networks/prod-vpc"
  workload_sa_email   = "app@my-gcp-project.iam.gserviceaccount.com"
  audit_profile       = "mutations_and_denials"
}
```

## Architecture & Resources Provisioned

### Direct Resources (`main.tf`)

- `google_model_armor_template.guardrail[0]` *(when `create_model_armor_template = true`)*: Provisions a regional Model Armor template named `coalesce(model_armor_template_id, "${var.name_prefix}-genai-armor")` with `INSPECT_AND_BLOCK` enforcement and audit logging enabled whenever `audit_profile != "minimal"`.
- `google_project_iam_member.vertex_ai_user`: Grants `roles/aiplatform.user` to `workload_sa_email` and `workforce_principal_set` (when configured).
- `google_project_iam_member.model_armor_user`: Grants `roles/modelarmor.user` to `workload_sa_email` and `workforce_principal_set` (when configured).

### Shared Base Resources (`module.shared` / `../_shared`)

- `google_cloud_run_v2_service.internal[0]` *(only when `deployment_topology == "cloud_run_internal"`)*: VPC-internal Cloud Run v2 service with Direct VPC Egress and `/healthz/ready` + `/healthz/live` probes on `:8092`.
- `google_logging_project_bucket_config.bridge_audit[0]`, `google_logging_project_sink.bridge_audit[0]`, and `google_project_iam_member.audit_sink_writer[0]` *(when `enable_immutable_audit_sink = true` and `audit_profile != "minimal"`)*: Layer 4 `bridge.audit.v1` audit bucket and sink.
- `google_project_iam_audit_config.data_access` *(when `enable_data_access_audit_logs = true` and `audit_profile != "minimal"`)*: Enables Data Access Audit Logs for `aiplatform.googleapis.com` and `modelarmor.googleapis.com`.
- `google_project_iam_member.audit_log_writer[0]` *(when `audit_profile != "minimal"`)* and `google_kms_crypto_key_iam_member.sts_session_aead[0]` *(when `auth_mode == "FEDERATED_PRINCIPAL"` and `sts_session_kms_key_id != null`)*.

### Bridge Environment Configuration (`locals.tf`)

Exports `GCP_PROJECT_ID`, `GCP_REGION`, `ENABLE_STS_BROKER`, `MODEL_ARMOR_SCAN_OUTPUT`, plus conditional `MODEL_ARMOR_TEMPLATE`, `MODEL_ROUTING_MAP` (JSON), and `VERTEX_FALLBACK_LOCATIONS` (comma-joined) into `bridge_env_vars`.

## Inputs

| Name | Description | Type | Default | Required |
|---|---|---|---|---|
| `project_id` | Target GCP Project ID hosting Vertex AI endpoints, Model Armor templates, audit sinks, IAM bindings, and optional internal Cloud Run services. | `string` | `n/a` | yes |
| `region` | Primary GCP region (for example, us-central1) for Vertex AI, Model Armor, and Cloud Run services. | `string` | `n/a` | yes |
| `name_prefix` | Naming prefix applied to managed resources for multi-environment isolation. | `string` | `"bridge"` | no |
| `deployment_topology` | Bridge deployment topology: sidecar_spec, cloud_run_internal, or resources_only. | `string` | `"sidecar_spec"` | no |
| `auth_mode` | 3-mode cryptographic caller identity: FEDERATED_PRINCIPAL, VERIFIED_HMAC_MAPPING, or WORKLOAD_PASSTHROUGH. | `string` | `"FEDERATED_PRINCIPAL"` | no |
| `workforce_identity_pool_id` | Optional GCP Workforce Identity Pool ID for FEDERATED_PRINCIPAL principalSubject attribution. | `string` | `null` | no |
| `oidc_jwks_uri` | Optional upstream IdP HTTPS OIDC JWKS URI. | `string` | `null` | no |
| `oidc_issuer` | Optional expected HTTPS OIDC issuer (iss) URL. | `string` | `null` | no |
| `sts_session_kms_key_id` | Optional Cloud KMS CryptoKey resource ID used to seal stateless AWS STS session tokens. | `string` | `null` | no |
| `audit_profile` | Cloud Audit Logs & Layer 4 bridge.audit.v1 profile: mutations_and_denials, compliance_strict, or minimal. | `string` | `"mutations_and_denials"` | no |
| `immutable_audit_retention_days` | Retention period in days (1-3650) for the Cloud Logging audit bucket. | `number` | `365` | no |
| `backend_profile` | Backing GCP profile: vertex-gemini-and-model-armor or vertex-model-garden-same-weights. | `string` | `"vertex-gemini-and-model-armor"` | no |
| `schema_mode` | Data representation mode: BILINGUAL_NATIVE or STRICT_ENVELOPE. | `string` | `"BILINGUAL_NATIVE"` | no |
| `auto_provision_dev` | Enables AUTO_PROVISION_DEV=true for non-production/emulator environments. | `bool` | `false` | no |
| `workload_sa_email` | Optional existing workload GCP Service Account email granted least-privilege Vertex AI & Model Armor IAM bindings. | `string` | `null` | no |
| `bridge_image_tag` | Pinned immutable OCI image tag or sha256 digest for the distroless genai-bedrock-aoai container. | `string` | `"v0.5.0"` | no |
| `vpc_network_id` | VPC network resource ID required when deployment_topology is cloud_run_internal. | `string` | `null` | no |
| `labels` | User GCP resource labels applied to managed resources. | `map(string)` | `{}` | no |
| `bridge_image_registry` | OCI image registry prefix for the bridge container image. | `string` | `"ghcr.io/mdhedley/cloud-migration-bridges"` | no |
| `listen_port` | Optional override for the bridge HTTP listen port (defaults to 8092 from _shared port map). | `number` | `null` | no |
| `enable_immutable_audit_sink` | When true and audit_profile != minimal, provisions the Cloud Logging audit bucket and sink. | `bool` | `true` | no |
| `allow_destructive_dev` | Enables ALLOW_DESTRUCTIVE_DEV=true for ephemeral dev teardown. | `bool` | `false` | no |
| `audit_log_raw_keys` | When true, logs raw identifiers in Layer 4 audit events. | `bool` | `false` | no |
| `audit_read_sample_rate` | Read sampling rate in [0.0, 1.0] for Layer 4 audit logs. | `number` | `0` | no |
| `oidc_audiences` | Optional list of accepted OIDC aud claim values. | `list(string)` | `[]` | no |
| `direct_path_enabled` | When true, sets GOOGLE_CLOUD_ENABLE_DIRECT_PATH_XDS=true. | `bool` | `false` | no |
| `create_model_armor_template` | When true, provisions a Google Cloud Model Armor template resource for prompt-injection, jailbreak, RAI, and optional SDP screening. | `bool` | `false` | no |
| `model_armor_template_id` | Template ID (when create_model_armor_template = true) or full existing Model Armor template resource name. | `string` | `null` | no |
| `model_armor_scan_output` | When true, also evaluates generated LLM responses via Model Armor :sanitizeModelResponse. | `bool` | `false` | no |
| `pi_jailbreak_confidence_level` | Model Armor prompt-injection & jailbreak confidence threshold. | `string` | `"MEDIUM_AND_ABOVE"` | no |
| `rai_harm_threshold` | Model Armor Responsible AI harm confidence threshold. | `string` | `"MEDIUM_AND_ABOVE"` | no |
| `enable_sdp_basic_filter` | When true, enables Model Armor basic Sensitive Data Protection (PII) filtering. | `bool` | `false` | no |
| `model_routing_map` | Explicit map of source Bedrock modelIds / Azure OpenAI deployments to Vertex AI model IDs or publisher resource paths. | `map(string)` | `{}` | no |
| `vertex_fallback_locations` | Ordered list of Vertex AI fallback locations (for example, ["us-east5", "global"]) retried on 429 DSQ exhaustion. | `list(string)` | `[]` | no |
| `enable_sts_broker` | Enables the built-in AWS STS AssumeRole/AssumeRoleWithWebIdentity endpoint on :8092. | `bool` | `true` | no |
| `enable_data_access_audit_logs` | When true and audit_profile != minimal, enables Data Access Audit Logs for aiplatform.googleapis.com and modelarmor.googleapis.com. | `bool` | `true` | no |

## Outputs

| Name | Description |
|---|---|
| `app_env_vars` | Application runtime environment variables for AWS Bedrock Runtime, STS, and Azure OpenAI. |
| `cloud_run_sidecar_container` | Cloud Run v2 multi-container sidecar definition exposing HTTP :8092. |
| `k8s_native_sidecar_spec` | Hardened GKE 1.29+ native sidecar initContainer specification exposing HTTP :8092. |
| `internal_service_uri` | Deterministic VPC-internal Cloud Run service URI when deployment_topology == cloud_run_internal. |
| `stage2_sdk_config` | Stage 2 SDK configuration object for zero-downtime migration. |
| `gcp_resource_ids` | Merged GCP resource IDs provisioned by this module and _shared. |
| `cloud_run_service_uri` | Live GCP-assigned Cloud Run v2 service URI populated after apply. |
| `audit_log_bucket_id` | Provisioned Cloud Logging audit bucket ID. |
| `effective_labels` | Merged FinOps and governance labels. |
| `bridge_env_vars` | Resolved bridge runtime environment map. |
| `app_container_depends_on` | Cloud Run v2 app container depends_on list referencing the bridge sidecar container name in sidecar_spec topology, else empty list. |
| `k8s_termination_grace_period_seconds` | Recommended Kubernetes Pod terminationGracePeriodSeconds for GKE 1.29+ native sidecar pods in sidecar_spec topology, else null. |
| `model_armor_template_name` | Resolved Google Cloud Model Armor template resource name when configured or provisioned, else null. |

## Testing

Run formatting, validation, and hermetic mock-provider `terraform test` checks from a temporary copy (or clean `.terraform/` afterwards) with zero GCP credentials required:

```bash
terraform fmt -check -recursive -diff terraform/
TMP_TF="$(mktemp -d)" && cp -R terraform/modules "$TMP_TF/modules"
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/genai-bedrock-aoai" init -backend=false -input=false -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/genai-bedrock-aoai" validate -no-color
GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 \
  terraform -chdir="$TMP_TF/modules/genai-bedrock-aoai" test -no-color
rm -rf "$TMP_TF"
```

## Related Documentation

- [Shared Base Module (`../_shared/README.md`)](../_shared/README.md)
- [Terraform Modules Index (`../README.md`)](../README.md)
- [Terraform and Deployment Topologies (`03-terraform-and-deployment-topologies.md`)](../../../docs/architecture/03-terraform-and-deployment-topologies.md)
- [Identity and Audit Architecture (`06-identity-and-audit-architecture.md`)](../../../docs/architecture/06-identity-and-audit-architecture.md)
- [GenAI Bedrock & Azure OpenAI Bridge Specification](../../../docs/specs/tier-2/01-genai-bedrock-aoai.md)

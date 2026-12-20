# Coding Agent Adoption Playbook (`cloud-migration-bridges` `v0.5.1`)

**Audience:** Coding agents (`Claude Code`, `OpenAI Codex`, `Antigravity / agy`, `Cursor`, `Windsurf`, `GitHub Copilot`) tasked with migrating an external AWS or Microsoft Azure application onto Google Cloud Platform using `cloud-migration-bridges`.

*(If you are contributing to `cloud-migration-bridges` itself, read [`AGENTS.md`](../AGENTS.md), [`GEMINI.md`](../GEMINI.md), and [`CONTRIBUTING.md`](../CONTRIBUTING.md) instead.)*

---

## 0. Fast Machine-Readable Ground Truth

Before proposing architecture, Terraform, or SDK changes, inspect these canonical sources rather than guessing:

| Need | Ground-Truth File |
|---|---|
| Complete catalog (all 15 bridges, 169 ops, 16 Terraform modules, 3 auth paths) | [`docs/portal/data.json`](portal/data.json) |
| Compact LLM summary | [`llms.txt`](../llms.txt) |
| Exact API support status (`supported` / `discovery_only` / `dev_only` / `unsupported`) | [`manifests/*.manifest.json`](../manifests/schema.json) |
| Exact Terraform inputs/defaults/validations | `terraform/modules/<slug>/variables.tf` and `terraform/modules/_shared/variables.tf` |
| Official runnable examples | [`quickstart-dynamodb`](../examples/quickstart-dynamodb/README.md), [`quickstart-cosmos`](../examples/quickstart-cosmos/README.md), [`quickstart-sqs-sns`](../examples/quickstart-sqs-sns/README.md), [`quickstart-s3-advanced`](../examples/quickstart-s3-advanced/README.md), [`quickstart-secrets-kms`](../examples/quickstart-secrets-kms/README.md), [`quickstart-genai`](../examples/quickstart-genai/README.md), [`hero-demos`](../examples/hero-demos/README.md) |

---

## 1. Deterministic 6-Step Adoption Procedure

### Step 1 — Separate Category 0 (Native GCP) From Bridge Workloads
Do **not** deploy a migration bridge when Google Cloud already speaks the wire protocol natively:
- MongoDB -> **Firestore with MongoDB compatibility**
- Apache Cassandra -> **Cloud Bigtable Cassandra proxy**
- Apache Kafka / Event Hubs Kafka protocol -> **Managed Service for Apache Kafka**
- Redis / Valkey -> **Memorystore**

### Step 2 — Run `bridge-compass scan` on the Target Application Repo
Install, build, or download a standalone release binary of `bridge-compass` ([`tools/bridge-compass/README.md`](../tools/bridge-compass/README.md)) and scan the user's application repository:

```bash
# Option A: Install via Go 1.26+
go install github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/cmd/bridge-compass@latest

# Option B: Build from a local checkout (outside bridges/go.work)
make build-compass  # -> ./bin/bridge-compass (or: cd tools/bridge-compass && GOWORK=off GOTOOLCHAIN=local go build -o ../../bin/bridge-compass ./cmd/bridge-compass)

bridge-compass scan /path/to/user-app --format json -o readiness.json
```

Read `readiness.json` and check:
- Detected canonical bridge slugs (`aws-dynamodb`, `azure-cosmos-nosql`, etc.).
- Any `BLOCKER_UNSUPPORTED` operations (surface these to the user before coding).
- Any `WARN_CONFIG_OR_SCALE` items (e.g., Cosmos Direct mode, >1 MiB documents, high-throughput FIFO ordering keys).

### Step 3 — Pick the Right Auth Mode & Topology (Do Not Over-Engineer Solo Projects)

| User Scenario | `deployment_topology` | `auth_mode` | Required Extra Setup |
|---|---|---|---|
| **Local dev / emulator / 60s test** | Docker Compose (`examples/quickstart-*`) | `WORKLOAD_PASSTHROUGH` | None (`AUTO_PROVISION_DEV=true` locally only) |
| **Personal GCP project / solo prototype / headless single-tenant worker** | `sidecar_spec` | `WORKLOAD_PASSTHROUGH` | Just `project_id`, `region`, and attached Cloud Run/GKE SA (NO GCP Org, NO KMS, NO Entra ID needed) |
| **Production / multi-user / regulated / enterprise** | `sidecar_spec` (default) or `cloud_run_internal` | `FEDERATED_PRINCIPAL` *(default)* | GCP Workload Identity Pool (project-level, no Org needed) OR Workforce Pool (Org-level) + `oidc_jwks_uri` + `oidc_issuer` (+ `sts_session_kms_key_id` for multi-replica AWS STS) |
| **Legacy VM / COTS appliance with hardcoded static keys** | `cloud_run_internal` or `sidecar_spec` | `VERIFIED_HMAC_MAPPING` | Verifier secret in GCP Secret Manager + per-caller target SA + `roles/iam.serviceAccountTokenCreator` |
| **Stage 3 native GCP cutover (retiring sidecars)** | `resources_only` | Keep existing | Zero data migration — Terraform preserves Firestore/Spanner/GCS/PubSub + IAM |

### Step 4 — Scaffold Terraform Modules

Either generate starter HCL automatically:

```bash
bridge-compass init-terraform /path/to/user-app --out-dir ./infra --topology sidecar_spec
```

Or reference individual modules directly via pinned Git subpath (`?ref=v0.5.1`):

```hcl
module "dynamodb_bridge" {
  source = "git::https://github.com/mdhedley/cloud-migration-bridges.git//terraform/modules/aws-dynamodb?ref=v0.5.1"

  project_id          = var.project_id
  region              = "us-central1"
  deployment_topology = "sidecar_spec"
  auth_mode           = "WORKLOAD_PASSTHROUGH" # Switch to "FEDERATED_PRINCIPAL" for multi-user prod
  backend_profile     = "firestore-native"     # Valid: "firestore-native" | "cloud-spanner" | "cloud-bigtable"

  tables = {
    Orders = { partition_key = { name = "PK", type = "S" }, sort_key = { name = "SK", type = "S" } }
  }
}
```

Then splat `module.<name>.cloud_run_sidecar_container` + `module.<name>.app_env_vars` into `google_cloud_run_v2_service` (or `module.<name>.k8s_native_sidecar_spec` into a GKE 1.29+ Deployment `init_container`).

### Step 5 — Wire Unmodified Application SDKs (Exact Port & Env Map)

| Bridge Slug | Port(s) | Primary App Env Override(s) | Critical SDK Requirement |
|---|---|---|---|
| `aws-dynamodb` | `:8081` | `AWS_ENDPOINT_URL_DYNAMODB`, `AWS_ENDPOINT_URL_DYNAMODB_STREAMS`, `AWS_ENDPOINT_URL_STS` | Alias DynamoDB reserved keywords (`#status`) in expressions |
| `azure-cosmos-nosql` | `:8082` | `COSMOS_ENDPOINT`, `COSMOS_CONNECTION_STRING`, `AZURE_STORAGE_TABLE_ENDPOINT` | **MUST** use **Gateway mode** over HTTPS + trust `/_explorer/emulator.pem` (`NODE_EXTRA_CA_CERTS` / `connection_verify` / JVM `trustStore`) |
| `aws-sqs-sns` | `:8083` | `AWS_ENDPOINT_URL_SQS`, `AWS_ENDPOINT_URL_SNS`, `AWS_ENDPOINT_URL_STS` | `_shared` auto-sets `sidecar_cpu_idle = false` for lease heartbeats |
| `azure-servicebus-queues` | `:8084`, AMQP `:5672` | `AZURE_SERVICEBUS_FULLY_QUALIFIED_NAMESPACE`, `AZURE_SERVICEBUS_CONNECTION_STRING`, `AZURE_STORAGE_QUEUE_ENDPOINT` | `_shared` auto-sets `sidecar_cpu_idle = false` |
| `aws-eventbridge` | `:8085` | `AWS_ENDPOINT_URL_EVENTBRIDGE`, `AWS_ENDPOINT_URL_STS` | Always use the full `EVENTBRIDGE` env suffix |
| `azure-eventgrid` | `:8086` | `EVENTGRID_TOPIC_ENDPOINT`, `AZURE_EVENTGRID_NAMESPACE_ENDPOINT` | Tier-B: Stage 1 -> Stage 3 direct |
| `aws-kinesis` | `:8087` | `AWS_ENDPOINT_URL_KINESIS`, `AWS_ENDPOINT_URL_CLOUDWATCH`, `AWS_ENDPOINT_URL_STS` | HTTP/2 `h2c` enabled for `SubscribeToShard` |
| `azure-eventhubs` | `:8088`, AMQP `:5673` | `EVENTHUB_FULLY_QUALIFIED_NAMESPACE`, `EVENTHUB_CONNECTION_STRING` | Optional GCS/BigQuery Capture via Terraform |
| `azure-blob-storage` | `:8089` | `AZURE_STORAGE_BLOB_ENDPOINT` | Recursive 32-ary GCS Compose handles >32 blocks automatically |
| `aws-s3-advanced` | `:8090` | `AWS_ENDPOINT_URL_S3`, `AWS_ENDPOINT_URL_STS` | Leave AWS SDK v2/v3 `aws-chunked` streaming enabled (supported natively) |
| `secrets-config-kms` | `:8091` | `AWS_ENDPOINT_URL_SECRETS_MANAGER`, `AWS_ENDPOINT_URL_SSM`, `AWS_ENDPOINT_URL_KMS`, `AWS_ENDPOINT_URL_STS`, `AZURE_KEYVAULT_URL`, `AZURE_APPCONFIG_ENDPOINT` | Default 60s TTL cache (`cache_ttl_seconds`) |
| `serverless-runtime-shims` | `:8080`, `:9001` | `AWS_LAMBDA_RUNTIME_API=127.0.0.1:9001` | Keeps Lambda `concurrency=1` safe default |
| `genai-bedrock-aoai` | `:8092` | `AWS_ENDPOINT_URL_BEDROCK_RUNTIME`, `AZURE_OPENAI_ENDPOINT`, `AWS_ENDPOINT_URL_STS` | Strict 4-tier routing; zero silent model swaps |
| `workflows-stepfunctions` | `:8093` | `AWS_ENDPOINT_URL_SFN`, `AZURE_LOGICAPPS_TRIGGER_ENDPOINT`, `AWS_ENDPOINT_URL_STS` | Use `bridge-asl-transpiler` for Step Functions ASL |
| `identity-cognito-entra` | `:8094` | `AWS_ENDPOINT_URL_COGNITO_IDENTITY_PROVIDER`, `ENTRA_AUTHORITY_ENDPOINT`, `AWS_ENDPOINT_URL_STS` | Auto-spills >950-byte JWT claims to Firestore |

### Step 6 — Verify Before Finishing

1. Run `terraform fmt -check && terraform validate` on generated Terraform.
2. Run a local quickstart smoke test (`examples/quickstart-{dynamodb,cosmos,sqs-sns,s3-advanced,secrets-kms,genai}/smoke.sh` — use `--lang <lang>` to target a single toolchain and `--no-compose` against an already-running bridge) or test the target app against a local bridge + GCP emulator.
3. Against a live bridge, verify `/healthz/ready` and run:
   ```bash
   bridge-compass doctor --bridge <slug> --bridge-url <url> --config stage2_sdk_config.json --strict
   ```
4. If any request returns non-2xx, read the **`X-Bridge-Error-Origin`** response header first:
   - `bridge-cpguard` (`403`): Provision table/queue/bucket in Terraform (do not enable `AUTO_PROVISION_DEV=true` in prod).
   - `bridge-semantic-strict` (`400`/`501`): Unsupported query/filter/model construct; rewrite or report via the Wasm Lab.
   - `bridge-auth` (`401`/`403`): Check `AUTH_MODE`, `OIDC_ISSUER` (Entra v2.0), `OIDC_JWKS_URI`, or KMS IAM.
   - `bridge-validation` (`400`): Malformed wire request or unaliased DynamoDB reserved keyword.
   - `gcp-upstream`: Check backing GCP resource existence, IAM roles, or GCP quotas.

---

## 2. Anti-Hallucination Checklist (Do NOT Generate These)

- **Do NOT** combine `deployment_topology = "cloud_run_internal"` with `auth_mode = "WORKLOAD_PASSTHROUGH"` (rejected at `terraform plan` and Go startup).
- **Do NOT** set `bridge_image_tag = "latest"` (use `"v0.5.1"` or an immutable `@sha256:` digest).
- **Do NOT** use `"firestore_enterprise"`, `"spanner"`, or `"bigtable"` for `backend_profile` — use `"firestore-native"`, `"cloud-spanner"`, or `"cloud-bigtable"`.
- **Do NOT** expect Spanner or Bigtable in the default container image unless built with `--build-arg GO_TAGS=nosql_multi_backend`.
- **Do NOT** invent Stage 2 wrapper packages for Tier-B bridges (`aws-eventbridge`, `azure-eventgrid`, `aws-kinesis`, `azure-eventhubs`, `serverless-runtime-shims`, `genai-bedrock-aoai`, `workflows-stepfunctions`, `identity-cognito-entra`). Only the 7 Tier-A bridges (`01`–`04`, `09`–`11`) + 5 `core` packages ship Stage 2 SDKs (40 total packages).
- **Do NOT** invent `bridge-compass bundle-repro` — the real command is `bridge-compass replay --capture <file> --export-repro <out.json>`.
- **Do NOT** invent combined multi-bridge Terraform subpaths, abbreviated `AWS_ENDPOINT_URL_*` env suffixes, or legacy package scopes — always use exact canonical per-bridge `//terraform/modules/<slug>` paths, exact `envOverrides` from `manifests/*.manifest.json`, and `@cloud-migration-bridges/` / `cloud-migration-bridges-*` Stage 2 package names.

---

## 3. Ready-to-Paste Prompt for Claude Code, Codex, or Antigravity (`agy`)

Give this prompt to your coding agent inside your AWS or Azure repository:

```text
Migrate this service to Google Cloud using https://github.com/mdhedley/cloud-migration-bridges (v0.5.1).
First read `llms.txt` and `docs/AGENT_ADOPTION.md` in that repo.
1. Run `bridge-compass scan` on this repo and report any Category 0 native GCP matches or BLOCKER_UNSUPPORTED calls.
2. Ask me whether this is a solo/prototype deployment (`WORKLOAD_PASSTHROUGH` sidecar) or enterprise production (`FEDERATED_PRINCIPAL`).
3. Scaffold pinned `//terraform/modules/<slug>?ref=v0.5.1` Terraform config using `sidecar_spec` (keep `BILINGUAL_NATIVE` and `AUTO_PROVISION_DEV=false`).
4. Wire endpoint env overrides without rewriting our business logic, and verify locally against the Firestore/PubSub/GCS emulator before finishing.
```

# Migration Playbooks Index (`docs/playbooks/`)

End-to-end operational guides for migrating AWS and Microsoft Azure workloads to Google Cloud Platform using `cloud-migration-bridges`, defaulting to **`Stage 1` (Drop-In Wire Sidecar) &rarr; `Stage 3` (Native Google Cloud SDKs & `resources_only` Sidecar Retirement)**, with **Stage 2** (`sdks/*/core` and the 7 stateful Tier-A bridges) as an optional accelerator.

---

## Playbook Catalog

| Playbook | Target Scenario | Key Services & Bridges |
|---|---|---|
| [**AWS Migration Playbook**](aws-migration-playbook.md) | AWS (`DynamoDB`, `SQS`/`SNS`, `EventBridge`, `S3`, `Secrets Manager`/`KMS`, `Lambda`) &rarr; GCP (`Cloud Run`, `Firestore`/`Spanner`, `Pub/Sub`, `Eventarc`, `GCS`, `Secret Manager`/`KMS`) | `aws-dynamodb` (`:8081`), `aws-sqs-sns` (`:8083`), `aws-eventbridge` (`:8085`), `aws-s3-advanced` (`:8090`), `secrets-config-kms` (`:8091`), `serverless-runtime-shims` (`:8080` / `:9001`) |
| [**Azure Migration Playbook**](azure-migration-playbook.md) | Azure (`.NET AKS`, `Cosmos DB`, `Service Bus`, `Blob Storage`, `Event Grid`, `Key Vault`, `Azure Functions`) &rarr; GCP (`GKE Autopilot`/`Cloud Run`, `Firestore`/`Spanner`, `Pub/Sub`, `GCS`, `Eventarc`, `Secret Manager`) | `azure-cosmos-nosql` (`:8082`), `azure-servicebus-queues` (`:8084` / AMQP `:5672`), `azure-eventgrid` (`:8086`), `azure-blob-storage` (`:8089`), `secrets-config-kms` (`:8091`), `serverless-runtime-shims` (`:8080`) |
| [**Stage 1 &rarr; Stage 3 Evolution Walkthrough**](stage1-to-stage3-evolution.md) | Zero-ETL progressive modernization from `bridge-compass scan` and `init-terraform` to `.native` escape hatches, `BILINGUAL_NATIVE` coexistence, and `resources_only` sidecar retirement | `bridge-compass`, 5-language Stage 2 SDKs (`Python`, `TypeScript`, `Java`, `C#/.NET`, `Go`), `terraform/modules/_shared` |
| [**Identity Federation Setup Guide (GCP, AWS & Azure)**](identity-federation-setup.md) | Step-by-step production and hybrid setup for Google Cloud Workforce/Workload Identity Federation, Microsoft Entra ID, AWS STS/Cognito/EKS/IAM, KMS STS sealing, and 4-layer Cloud Audit Log verification | All Tier-1 & Tier-2 bridges (`FEDERATED_PRINCIPAL`, `VERIFIED_HMAC_MAPPING`, `WORKLOAD_PASSTHROUGH`) |
| [**Package & Module Registry Publishing (`v0.6.0`)**](registry-publishing.md) | Homebrew tap, POSIX CLI installer, Go module proxy tags, `publish-sdks.yml` (PyPI OIDC, npm, NuGet, Maven Central), and Terraform/OpenTofu Registry publishing guide | CLIs (`bridge-compass`, `bridge-asl-transpiler`), 40 Stage 2 SDKs, 15 Terraform modules |

---

## Canonical Reference Resources

- **Interactive Compatibility Portal**: [Compatibility Portal (`docs/portal/index.html`)](../portal/index.html) (served locally via `python3 -m http.server --directory docs/portal 8000`) — generated 1:1 from all 11 manifests (covering all 15 Tier-1 & Tier-2 bridges) in [`manifests/`](../../manifests/schema.json).
- **60-Second Local Quickstarts & Hero Demos**:
  - [DynamoDB Quickstart (`examples/quickstart-dynamodb/`)](../../examples/quickstart-dynamodb/README.md) &middot; [Cosmos DB HTTPS Quickstart (`examples/quickstart-cosmos/`)](../../examples/quickstart-cosmos/README.md) &middot; [SQS/SNS Quickstart (`examples/quickstart-sqs-sns/`)](../../examples/quickstart-sqs-sns/README.md) &middot; [S3 Advanced Quickstart (`examples/quickstart-s3-advanced/`)](../../examples/quickstart-s3-advanced/README.md) &middot; [Secrets/KMS Quickstart (`examples/quickstart-secrets-kms/`)](../../examples/quickstart-secrets-kms/README.md) &middot; [GenAI Quickstart (`examples/quickstart-genai/`)](../../examples/quickstart-genai/README.md)
  - [Unmodified Official-Repo Hero Demos (`examples/hero-demos/`)](../../examples/hero-demos/README.md)
  - Sanitized repro bundle export: `bridge-compass replay --capture <capture.ndjson> --export-repro repro-bundle.json`
- **Architecture Guides**:
  - [Three-Stage Evolution Model & `BILINGUAL_NATIVE` Contract](../architecture/02-three-stage-evolution-model.md)
  - [Terraform Topologies & `_shared` Contract](../architecture/03-terraform-and-deployment-topologies.md)
  - [`bridge-compass` Scanner & Conformance](../architecture/05-bridge-compass-and-conformance.md)
  - [Identity Federation (`FEDERATED_PRINCIPAL`) & 4-Layer Audit](../architecture/06-identity-and-audit-architecture.md)
  - [Scale & Chaos Benchmarks](../benchmarks/README.md)
- **Tier-2 Extension Specifications & Manifests**:
  - GenAI (`genai-bedrock-aoai`, `:8092`): [Spec](../specs/tier-2/01-genai-bedrock-aoai.md) &middot; [Manifest](../../manifests/genai-bedrock-aoai.manifest.json)
  - Workflows (`workflows-stepfunctions`, `:8093` + `bridge-asl-transpiler`): [Spec](../specs/tier-2/02-workflows-stepfunctions.md) &middot; [Manifest](../../manifests/workflows-stepfunctions.manifest.json)
  - Identity (`identity-cognito-entra`, `:8094`): [Spec](../specs/tier-2/03-identity-cognito-entra.md) &middot; [Manifest](../../manifests/identity-cognito-entra.manifest.json)

---

## Verification & Cohort Commands (`Makefile`)

Run repository unit, lint, benchmark, and emulator verification from the repository root (`Makefile`):

```bash
# 1. Regenerate / verify compatibility portal sync with manifests
PYTHONDONTWRITEBYTECODE=1 python3 scripts/generate_portal.py --check

# 2. Format, static lint, and unit tests across Go bridges, 5-language SDKs, and Terraform
make fmt-check
make lint
make test-unit

# 3. Local mockgcp conformance integration & polyglot SDK wire canary
make test-integration
make test-sdk-canary

# 4. Performance and chaos budget verification
make bench

# 5. Live-GCP Layer 3 cohort lifecycle (explicit GCP_PROJECT_ID required; never runs in PR CI)
make cohort-up GCP_PROJECT_ID=my-sandbox-project COHORT=all
make cohort-verify GCP_PROJECT_ID=my-sandbox-project COHORT=all
make cohort-destroy GCP_PROJECT_ID=my-sandbox-project COHORT=all
```

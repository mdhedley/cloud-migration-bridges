# `genai-bedrock-aoai` Composable Terraform Module

Provisions optional Google Cloud Model Armor templates (`google_model_armor_template`), least-privilege Vertex AI & Model Armor IAM bindings (`roles/aiplatform.user`, `roles/modelarmor.user`), Data Access Audit Logs, and Stage 1 / Stage 2 wiring for the unified `genai-bedrock-aoai` Tier-2 bridge (HTTP `:8092`, supporting AWS Bedrock Runtime `Converse`/`ConverseStream`/`InvokeModel*`/`ApplyGuardrail` and Azure OpenAI Chat Completions / Responses / Embeddings).

## Topologies

- `sidecar_spec` (default): Exposes `127.0.0.1:8092` via `cloud_run_sidecar_container` and `k8s_native_sidecar_spec`, populating `AWS_ENDPOINT_URL_BEDROCK_RUNTIME`, `AWS_ENDPOINT_URL_STS`, and `AZURE_OPENAI_ENDPOINT` in `app_env_vars`.
- `cloud_run_internal`: Deploys a VPC-internal Cloud Run v2 service with Direct VPC Egress (`WORKLOAD_PASSTHROUGH` is rejected at `plan` time).
- `resources_only`: Stage 2/3 sidecar retirement emitting `stage2_sdk_config` and `GCP_PROJECT_ID`/`GCP_REGION` app environment variables while retaining Model Armor & IAM resources.

## Security & Least Privilege

- Grants only `roles/aiplatform.user` and `roles/modelarmor.user` to `workload_sa_email` and `workforce_principal_set` (never `roles/aiplatform.admin` or `roles/modelarmor.admin`).
- Rejects `deployment_topology = "cloud_run_internal"` combined with `auth_mode = "WORKLOAD_PASSTHROUGH"`.

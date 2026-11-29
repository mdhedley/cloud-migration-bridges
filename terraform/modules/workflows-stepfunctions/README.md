# `workflows-stepfunctions` Composable Terraform Module

Provisions Google Cloud Workflows (`google_workflows_workflow`) from transpiled `.workflows.yaml` definitions, optional Cloud Tasks Distributed Map fan-out queues (`google_cloud_tasks_queue`), least-privilege Workflows & Cloud Tasks IAM bindings (`roles/workflows.invoker`, `roles/workflows.viewer`, conditional `roles/cloudtasks.enqueuer`), Data Access Audit Logs, and Stage 1 / Stage 2 wiring for the unified `workflows-stepfunctions` Tier-2 bridge (HTTP `:8093`, supporting AWS Step Functions `AWSStepFunctions.*` / `AmazonStatesService.*`, STS broker, and Azure Logic Apps / Durable Functions HTTP triggers).

## Topologies

- `sidecar_spec` (default): Exposes `127.0.0.1:8093` via `cloud_run_sidecar_container` and `k8s_native_sidecar_spec`, populating `AWS_ENDPOINT_URL_STATES`, `AWS_ENDPOINT_URL_STS`, and `AZURE_LOGICAPPS_TRIGGER_ENDPOINT` in `app_env_vars`.
- `cloud_run_internal`: Deploys a VPC-internal Cloud Run v2 service with Direct VPC Egress (`WORKLOAD_PASSTHROUGH` is rejected at `plan` time).
- `resources_only`: Stage 2/3 sidecar retirement emitting `stage2_sdk_config` and `GCP_PROJECT_ID`/`GCP_REGION` app environment variables while retaining Cloud Workflows, Cloud Tasks, and IAM resources.

## Security & Least Privilege

- Grants only `roles/workflows.invoker`, `roles/workflows.viewer`, and (when Cloud Tasks fan-out is enabled) `roles/cloudtasks.enqueuer` to `workload_sa_email` and `workforce_principal_set` (never `roles/workflows.admin`, `roles/cloudtasks.admin`, or `roles/editor`).
- Rejects `deployment_topology = "cloud_run_internal"` combined with `auth_mode = "WORKLOAD_PASSTHROUGH"`.

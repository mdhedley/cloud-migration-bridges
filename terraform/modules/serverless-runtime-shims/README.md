# `serverless-runtime-shims` Terraform Module (`12-serverless-runtime-shims`)

Composable Terraform module wrapping `../_shared` for `12-serverless-runtime-shims` (`:8080` ingress / `:9001` Lambda Runtime API loopback).

## Safety Defaults
- `bridge_slug = "serverless-runtime-shims"` (port `8080` in `../_shared`)
- `max_instance_request_concurrency` defaults to `1` when `source_runtime = "aws-lambda"` (preventing single-threaded Lambda global state races) and `80` when `source_runtime = "azure-functions"`.
- `sidecar_cpu_idle = true` and `sidecar_startup_cpu_boost = true` by default.
- Pub/Sub push triggers enforce `timeout_seconds <= 580` and `ack_deadline_seconds >= timeout_seconds + 10` (and `<= 600s`) to prevent 10-minute Pub/Sub duplicate delivery.
- Rejects `deployment_topology = "cloud_run_internal"` paired with `auth_mode = "WORKLOAD_PASSTHROUGH"`.

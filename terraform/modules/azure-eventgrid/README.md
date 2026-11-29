# Composable Terraform Module: `azure-eventgrid`

Provisions **Google Cloud Eventarc Advanced** (`google_eventarc_message_bus`, `google_eventarc_pipeline`, `google_eventarc_enrollment`) for Azure Event Grid Custom Topics and multi-tenant Event Domains (`egdomaintopic`), **Cloud Pub/Sub** topics/pull subscriptions/DLQs for Event Grid Namespaces (`2024-06-01`), least-privilege IAM bindings, and the `azure-eventgrid` Stage 1 sidecar / VPC-internal Cloud Run gateway configuration via `../_shared`.

## Canonical Port & Env Vars
- Default sidecar port: **`:8086`**
- Application environment variables (`app_env_vars`): `AZURE_EVENTGRID_ENDPOINT`, `EVENTGRID_TOPIC_ENDPOINT`, `AZURE_EVENTGRID_NAMESPACE_ENDPOINT`
- Default auth mode: `FEDERATED_PRINCIPAL` (`WORKLOAD_PASSTHROUGH` is rejected on `cloud_run_internal`)
- Default schema mode: `BILINGUAL_NATIVE` (`STRICT_ENVELOPE` opt-in)

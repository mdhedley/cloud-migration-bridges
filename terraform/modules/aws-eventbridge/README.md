# Composable Terraform Module: `aws-eventbridge`

Provisions **Google Cloud Eventarc Advanced** (`google_eventarc_message_bus`, `google_eventarc_enrollment`, `google_eventarc_pipeline`), optional `pubsub_hybrid` topics, archive Pub/Sub topics, least-privilege IAM bindings, and the `aws-eventbridge` Stage 1 sidecar / VPC-internal Cloud Run gateway configuration via `../_shared`.

## Canonical Port & Env Vars
- Default sidecar port: **`:8085`**
- Application environment variables (`app_env_vars`): `AWS_ENDPOINT_URL_EVENTBRIDGE`, `AWS_ENDPOINT_URL_STS`
- Default auth mode: `FEDERATED_PRINCIPAL` (`WORKLOAD_PASSTHROUGH` is rejected on `cloud_run_internal`)
- Default schema mode: `BILINGUAL_NATIVE` (`STRICT_ENVELOPE` opt-in)

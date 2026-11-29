# Terraform Module: `azure-eventhubs` (08-azure-eventhubs)

Composable GCP Cloud Pub/Sub & bridge deployment module replacing Azure Event Hubs (`:8088` HTTP REST / WebSocket AMQP-over-WS + `:5673` AMQP 1.0 TCP).

## Features
- Wraps `../_shared` with `bridge_slug = "azure-eventhubs"`, `source_cloud = "azure"`, `amqp_tcp_port = 5673`, and `enable_pubsub_seek_role = true` (`sidecar_cpu_idle` defaults to `false`).
- Provisions per-hub `google_pubsub_topic` (`eh-<hub>`) with optional CMEK (`sts_session_kms_key_id`) and configurable retention.
- Provisions per-(hub, consumer_group, partition) `google_pubsub_subscription` (`eh-<hub>-<cg>-p<id>`) with `filter = "attributes._eh_part = \"<id>\""`, `enable_message_ordering = true`, and `retain_acked_messages = true`.
- Optional Event Hubs Capture export subscriptions to Cloud Storage (`enable_capture_gcs`) or BigQuery (`enable_capture_bigquery`).
- Emits `AZURE_EVENTHUBS_ENDPOINT` and `EVENTHUB_FULLY_QUALIFIED_NAMESPACE` for Stage 1 client zero-code wiring, plus `stage2_sdk_config` for Stage 2 migration.

# `aws-kinesis` Terraform Module

Composable Terraform module (`>= 1.9.0`) provisioning GCP backing infrastructure for **07-aws-kinesis** (`:8087`, `h2c` streaming, `cpu_idle = false`) via `../_shared`.

## Architecture Mapping

- **Stream -> Cloud Pub/Sub Topic**: `kin-<stream>` (with optional CMEK via `sts_session_kms_key_id`).
- **Consumer x Virtual Shard -> Ordered Pub/Sub Subscription**: `kin-<stream>-<consumer>-shard-<000000000000..>` with `enable_message_ordering = true`, `retain_acked_messages = true`, and `filter = attributes._kin_shard = "shardId-..."`.
- **Pub/Sub Seek Replay**: `_shared` creates a least-privilege custom IAM role granting `pubsub.subscriptions.consume`, `pubsub.subscriptions.get`, and `pubsub.subscriptions.seek` and binds it to each shard subscription when `workload_sa_email` is set.
- **Stage 1 -> Stage 2 -> Stage 3**: Supports `sidecar_spec`, `cloud_run_internal`, and `resources_only` topologies identically across all modules.

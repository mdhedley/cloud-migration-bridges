# `azure-blob-storage` Composable Terraform Module

Provisions Google Cloud Storage (GCS) buckets, `_bridge_staging/` lifecycle cleanup rules, optional CMEK bindings, resource-level least-privilege IAM, and Stage 1 / Stage 2 bridge wiring for `09-azure-blob-storage` (HTTP `:8089`).

## Security & Least Privilege

- Bucket access is granted strictly via resource-level `google_storage_bucket_iam_member` (`roles/storage.objectUser` and `roles/storage.legacyBucketReader`) — never project-level Storage IAM roles.
- Enforces `uniform_bucket_level_access` and `public_access_prevention = "enforced"` by default.
- Rejects `cloud_run_internal` combined with `WORKLOAD_PASSTHROUGH`.

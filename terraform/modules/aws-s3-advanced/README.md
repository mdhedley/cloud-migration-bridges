# `aws-s3-advanced` Composable Terraform Module

Provisions Google Cloud Storage (GCS) buckets with versioning, Object Lock / retention policies, `_bridge_staging/` multipart upload cleanup rules, CMEK, resource-level least-privilege IAM, and Stage 1 / Stage 2 wiring for `10-aws-s3-advanced` (HTTP `:8090`).

## Security & Least Privilege

- Bucket access is granted strictly via resource-level `google_storage_bucket_iam_member` (`roles/storage.objectUser` and `roles/storage.legacyBucketReader`) — never project-level Storage IAM roles.
- Enforces `uniform_bucket_level_access = true` and `public_access_prevention = "enforced"`.
- Rejects `cloud_run_internal` combined with `WORKLOAD_PASSTHROUGH`.

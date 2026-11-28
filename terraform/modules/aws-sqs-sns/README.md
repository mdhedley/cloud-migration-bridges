# `aws-sqs-sns` Terraform Module

Provisions GCP backing infrastructure (Cloud Pub/Sub topics & subscriptions, optional Cloud Tasks delay queue, optional Firestore FIFO dedup IAM, least-privilege IAM, custom Pub/Sub Seek role, Cloud Run sidecar / internal service / GKE initContainer specs, and immutable Cloud Audit Logging) for the `03-aws-sqs-sns` migration bridge (`:8083`).

Composes `../_shared` with `bridge_slug = "aws-sqs-sns"`, `source_cloud = "aws"`, and `enable_pubsub_seek_role = true`.

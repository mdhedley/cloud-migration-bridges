locals {
  ephemeral_labels = {
    ci_ephemeral  = "true"
    expires_epoch = tostring(var.expires_epoch)
    run_id        = var.run_id
    managed_by    = "layer3-cohort"
  }

  bridge_ports = {
    "serverless-runtime-shims" = 8080
    "aws-dynamodb"             = 8081
    "azure-cosmos-nosql"       = 8082
    "aws-sqs-sns"              = 8083
    "azure-servicebus-queues"  = 8084
    "aws-eventbridge"          = 8085
    "azure-eventgrid"          = 8086
    "aws-kinesis"              = 8087
    "azure-eventhubs"          = 8088
    "azure-blob-storage"       = 8089
    "aws-s3-advanced"          = 8090
    "secrets-config-kms"       = 8091
    "genai-bedrock-aoai"       = 8092
    "workflows-stepfunctions"  = 8093
    "identity-cognito-entra"   = 8094
  }

  streaming_lease_bridges = toset([
    "aws-sqs-sns",
    "azure-servicebus-queues",
    "aws-kinesis",
    "azure-eventhubs",
    "azure-eventgrid",
  ])

  firestore_database_name = trim(substr("cohort-${var.run_id}", 0, 63), "-")
  spanner_instance_name   = trim(substr("cohort-${var.run_id}", 0, 30), "-")
  spanner_display_name    = trim(substr("L3 ${var.run_id}", 0, 30), "-")
  spanner_ddb_db_name     = "bridge_documents"
  bigtable_instance_name  = trim(substr("bt-${var.run_id}", 0, 30), "-")
  bigtable_cluster_id     = "${trim(substr("bt-${var.run_id}", 0, 27), "-")}-c1"
  bigtable_table_name     = "bridge_kv"
  gcs_bucket_name         = trim(substr("${var.project_id}-cohort-${var.run_id}", 0, 63), "-")
  pubsub_topic_prefix     = trim(substr("cohort-${var.run_id}", 0, 120), "-")
  secret_id               = trim(substr("cohort-${var.run_id}-secret", 0, 120), "-")
  cloud_tasks_queue_name  = trim(substr("cohort-${var.run_id}-tasks", 0, 100), "-")
  eventarc_bus_name       = trim(substr("cohort-${var.run_id}-bus", 0, 63), "-")

  effective_cohort_test_kms_key_id = coalesce(
    var.cohort_test_kms_key_id,
    "projects/${var.project_id}/locations/${var.region}/keyRings/bridge-ci-persistent-ring/cryptoKeys/bridge-cohort-test-key",
  )

  effective_backend_profile = (
    var.enable_bigtable
    ? "BIGTABLE"
    : coalesce(var.nosql_backend_profile, "FIRESTORE_ENTERPRISE")
  )

  trimmed_image_tag = trimspace(var.image_tag)
  bridge_images = {
    for bridge in var.active_bridges : bridge => (
      startswith(local.trimmed_image_tag, "@sha256:")
      ? "${var.image_registry}/${bridge}${local.trimmed_image_tag}"
      : startswith(local.trimmed_image_tag, "sha256:")
      ? "${var.image_registry}/${bridge}@${local.trimmed_image_tag}"
      : "${var.image_registry}/${bridge}:${local.trimmed_image_tag}"
    )
  }

  cloud_run_service_names = {
    for bridge in var.active_bridges :
    bridge => trim(substr("${bridge}-${var.run_id}", 0, 49), "-")
  }
}

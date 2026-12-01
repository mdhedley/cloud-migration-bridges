output "service_urls" {
  description = "Map of deployed canonical bridge slug to Cloud Run v2 HTTPS URL."
  value       = { for k, svc in google_cloud_run_v2_service.bridge : k => svc.uri }
}

output "service_names" {
  description = "Map of deployed canonical bridge slug to Cloud Run v2 service name."
  value       = { for k, svc in google_cloud_run_v2_service.bridge : k => svc.name }
}

output "firestore_database_id" {
  description = "Ephemeral Firestore Native database name."
  value       = google_firestore_database.cohort.name
}

output "spanner_instance_name" {
  description = "Shared 100-PU Spanner instance name."
  value       = google_spanner_instance.shared.name
}

output "spanner_ddb_database" {
  description = "Spanner database name containing bridge_documents."
  value       = google_spanner_database.ddb.name
}

output "bigtable_instance_name" {
  description = "Ephemeral 1-node Bigtable instance name when enable_bigtable is true, else null."
  value       = var.enable_bigtable ? google_bigtable_instance.ephemeral[0].name : null
}

output "bigtable_table_name" {
  description = "Ephemeral Bigtable table name when enable_bigtable is true, else null."
  value       = var.enable_bigtable ? google_bigtable_table.kv[0].name : null
}

output "gcs_bucket_name" {
  description = "Ephemeral GCS bucket name (force_destroy=true)."
  value       = google_storage_bucket.cohort.name
}

output "pubsub_topic_prefix" {
  description = "Prefix used for ephemeral standard and FIFO Pub/Sub topics and subscriptions."
  value       = local.pubsub_topic_prefix
}

output "secret_name" {
  description = "Ephemeral Secret Manager secret resource name."
  value       = google_secret_manager_secret.cohort.name
}

output "cloud_tasks_queue_name" {
  description = "Ephemeral Cloud Tasks queue name."
  value       = google_cloud_tasks_queue.cohort.name
}

output "eventarc_message_bus_id" {
  description = "Ephemeral Eventarc Advanced MessageBus ID used by aws-eventbridge."
  value       = google_eventarc_message_bus.cohort.message_bus_id
}

output "run_id" {
  description = "Ephemeral Layer 3 run identifier."
  value       = var.run_id
}

output "expires_epoch" {
  description = "Numeric Unix epoch expiration timestamp."
  value       = var.expires_epoch
}

provider "google" {
  project = var.project_id
  region  = var.region
}

# ==============================================================================
# Ephemeral NoSQL Backends: Firestore Native, 100-PU Spanner, Conditional Bigtable
# ==============================================================================

resource "google_firestore_database" "cohort" {
  project                           = var.project_id
  name                              = local.firestore_database_name
  location_id                       = var.region
  type                              = "FIRESTORE_NATIVE"
  concurrency_mode                  = "OPTIMISTIC"
  point_in_time_recovery_enablement = "POINT_IN_TIME_RECOVERY_ENABLED"
  deletion_policy                   = "DELETE"
}

resource "google_spanner_instance" "shared" {
  project          = var.project_id
  name             = local.spanner_instance_name
  config           = "regional-${var.region}"
  display_name     = local.spanner_display_name
  processing_units = 100
  labels           = local.ephemeral_labels
}

resource "google_spanner_database" "ddb" {
  project             = var.project_id
  instance            = google_spanner_instance.shared.name
  name                = local.spanner_ddb_db_name
  deletion_protection = false

  ddl = [
    "CREATE TABLE bridge_documents (collection STRING(1024) NOT NULL, doc_id STRING(2048) NOT NULL, fields_json JSON NOT NULL, update_time TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true), expire_at TIMESTAMP, lsn INT64 NOT NULL) PRIMARY KEY (collection, doc_id)",
  ]
}

resource "google_bigtable_instance" "ephemeral" {
  count = var.enable_bigtable ? 1 : 0

  project             = var.project_id
  name                = local.bigtable_instance_name
  deletion_protection = false
  labels              = local.ephemeral_labels

  cluster {
    cluster_id   = local.bigtable_cluster_id
    zone         = "${var.region}-a"
    num_nodes    = 1
    storage_type = "SSD"
  }
}

resource "google_bigtable_table" "kv" {
  count = var.enable_bigtable ? 1 : 0

  project       = var.project_id
  name          = local.bigtable_table_name
  instance_name = google_bigtable_instance.ephemeral[0].name

  column_family {
    family = "d"
  }
}

# ==============================================================================
# Ephemeral Messaging, Storage, Secrets, Tasks & Eventarc Resources
# ==============================================================================

resource "google_pubsub_topic" "standard" {
  project = var.project_id
  name    = "${local.pubsub_topic_prefix}-std"
  labels  = local.ephemeral_labels
}

resource "google_pubsub_subscription" "standard" {
  project                    = var.project_id
  name                       = "${local.pubsub_topic_prefix}-std-sub"
  topic                      = google_pubsub_topic.standard.id
  ack_deadline_seconds       = 30
  message_retention_duration = "3600s"
  labels                     = local.ephemeral_labels
}

resource "google_pubsub_topic" "fifo" {
  project = var.project_id
  name    = "${local.pubsub_topic_prefix}-fifo"
  labels  = local.ephemeral_labels
}

resource "google_pubsub_subscription" "fifo" {
  project                    = var.project_id
  name                       = "${local.pubsub_topic_prefix}-fifo-sub"
  topic                      = google_pubsub_topic.fifo.id
  ack_deadline_seconds       = 30
  message_retention_duration = "3600s"
  enable_message_ordering    = true
  labels                     = local.ephemeral_labels
}

resource "google_storage_bucket" "cohort" {
  project                     = var.project_id
  name                        = local.gcs_bucket_name
  location                    = var.region
  uniform_bucket_level_access = true
  force_destroy               = true
  labels                      = local.ephemeral_labels
}

resource "google_storage_bucket_iam_member" "cohort_bucket_object_admin" {
  bucket = google_storage_bucket.cohort.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${var.ci_train_sa_email}"
}

resource "google_secret_manager_secret" "cohort" {
  project   = var.project_id
  secret_id = local.secret_id
  labels    = local.ephemeral_labels

  replication {
    auto {}
  }
}

resource "google_secret_manager_secret_version" "cohort" {
  secret      = google_secret_manager_secret.cohort.id
  secret_data = "{\"cohort\":\"layer3\",\"api_key\":\"cohort-initial-secret\"}"
}

resource "google_cloud_tasks_queue" "cohort" {
  project  = var.project_id
  name     = local.cloud_tasks_queue_name
  location = var.region
}

resource "google_eventarc_message_bus" "cohort" {
  project        = var.project_id
  location       = var.region
  message_bus_id = local.eventarc_bus_name
  display_name   = "Layer 3 Cohort (${var.run_id})"
  labels         = local.ephemeral_labels
}

# ==============================================================================
# Ephemeral Cloud Run v2 Bridges (IAM-Protected, Zero allUsers)
# ==============================================================================

resource "google_cloud_run_v2_service" "bridge" {
  for_each = var.active_bridges

  project             = var.project_id
  location            = var.region
  name                = local.cloud_run_service_names[each.key]
  ingress             = "INGRESS_TRAFFIC_ALL"
  deletion_protection = false
  labels              = local.ephemeral_labels

  template {
    service_account = var.ci_train_sa_email
    labels          = local.ephemeral_labels

    scaling {
      min_instance_count = 0
      max_instance_count = 1
    }

    containers {
      name  = "bridge"
      image = local.bridge_images[each.key]

      ports {
        name           = "http1"
        container_port = local.bridge_ports[each.key]
      }

      resources {
        limits = {
          cpu    = "1"
          memory = "512Mi"
        }
        cpu_idle          = !contains(local.streaming_lease_bridges, each.key)
        startup_cpu_boost = true
      }

      startup_probe {
        initial_delay_seconds = 0
        timeout_seconds       = 2
        period_seconds        = 2
        failure_threshold     = 30
        http_get {
          path = "/healthz/ready"
          port = local.bridge_ports[each.key]
        }
      }

      liveness_probe {
        initial_delay_seconds = 10
        timeout_seconds       = 2
        period_seconds        = 15
        failure_threshold     = 3
        http_get {
          path = "/healthz/live"
          port = local.bridge_ports[each.key]
        }
      }

      env {
        name  = "BRIDGE_NAME"
        value = each.key
      }
      env {
        name  = "BRIDGE_LISTEN_ADDR"
        value = "0.0.0.0:${local.bridge_ports[each.key]}"
      }
      env {
        name  = "BRIDGE_SHUTDOWN_DRAIN_DELAY"
        value = "3s"
      }
      env {
        name  = "BRIDGE_SHUTDOWN_TIMEOUT"
        value = "25s"
      }
      env {
        name  = "GCP_PROJECT_ID"
        value = var.project_id
      }
      env {
        name  = "GOOGLE_CLOUD_PROJECT"
        value = var.project_id
      }
      env {
        name  = "GCP_REGION"
        value = var.region
      }
      env {
        name  = "FIRESTORE_DATABASE_ID"
        value = google_firestore_database.cohort.name
      }
      env {
        name  = "SPANNER_INSTANCE_ID"
        value = google_spanner_instance.shared.name
      }
      env {
        name  = "SPANNER_DATABASE_ID"
        value = google_spanner_database.ddb.name
      }
      env {
        name  = "BIGTABLE_INSTANCE_ID"
        value = contains(["aws-dynamodb", "azure-cosmos-nosql"], each.key) && var.enable_bigtable ? google_bigtable_instance.ephemeral[0].name : ""
      }
      env {
        name  = "BIGTABLE_TABLE_NAME"
        value = contains(["aws-dynamodb", "azure-cosmos-nosql"], each.key) ? (var.enable_bigtable ? google_bigtable_table.kv[0].name : local.bigtable_table_name) : ""
      }
      env {
        name  = "BACKEND_PROFILE"
        value = contains(["aws-dynamodb", "azure-cosmos-nosql"], each.key) ? local.effective_backend_profile : "FIRESTORE_ENTERPRISE"
      }
      env {
        name  = "STS_SESSION_KMS_KEY_ID"
        value = var.sts_session_kms_key_id
      }
      env {
        name  = "AZURE_UDK_MASTER_KEY"
        value = each.key == "azure-blob-storage" ? base64sha256("cohort-udk:${var.project_id}:${var.run_id}") : ""
      }
      dynamic "env" {
        for_each = each.key == "workflows-stepfunctions" ? [1] : []
        content {
          name  = "SFN_TASK_TOKEN_SECRET"
          value = base64sha256("cohort-sfn-task-token:${var.project_id}:${var.run_id}")
        }
      }
      env {
        name  = "COHORT_TEST_KMS_KEY_ID"
        value = local.effective_cohort_test_kms_key_id
      }
      env {
        name  = "GCS_BUCKET_NAME"
        value = google_storage_bucket.cohort.name
      }
      env {
        name  = "E2E_S3_BUCKET"
        value = google_storage_bucket.cohort.name
      }
      env {
        name  = "E2E_AZURE_BLOB_CONTAINER"
        value = google_storage_bucket.cohort.name
      }
      dynamic "env" {
        for_each = each.key == "aws-dynamodb" ? [1] : []
        content {
          name = "BRIDGE_DDB_TABLES_JSON"
          value = jsonencode([
            {
              name = "cohort_orders_${replace(var.run_id, "-", "_")}"
              pk = {
                name = "PK"
                type = "S"
              }
              sk = {
                name = "SK"
                type = "S"
              }
              gsis = {
                GSI1 = {
                  name           = "GSI1"
                  isGsi          = true
                  pk             = { name = "GSI1PK", type = "S" }
                  sk             = { name = "GSI1SK", type = "S" }
                  projectionType = "ALL"
                }
              }
              streamEnabled = true
            }
          ])
        }
      }
      dynamic "env" {
        for_each = each.key == "azure-cosmos-nosql" ? [1] : []
        content {
          name = "BRIDGE_COSMOS_CATALOG_JSON"
          value = jsonencode({
            databases = {
              cohortdb = {
                containers = {
                  orders = {
                    partitionKeyPaths = ["/pk"]
                  }
                }
              }
            }
            tables = ["vectable"]
          })
        }
      }
      env {
        name  = "LEASE_STORE"
        value = "firestore"
      }
      env {
        name  = "FIFO_DEDUP_STORE"
        value = "firestore"
      }
      env {
        name  = "ENABLE_FIRESTORE_STATE"
        value = "true"
      }
      env {
        name  = "BRIDGE_SEMANTIC_MODE"
        value = "strict"
      }
      env {
        name  = "AUTH_MODE"
        value = "FEDERATED_PRINCIPAL"
      }
      env {
        name  = "WORKLOAD_IDENTITY_POOL_ID"
        value = var.federated_pool_id
      }
      env {
        name  = "FEDERATED_TEST_POOL_ID"
        value = var.federated_pool_id
      }
      env {
        name  = "OIDC_JWKS_JSON"
        value = var.oidc_jwks_json
      }
      env {
        name  = "OIDC_JWKS_URI"
        value = var.oidc_jwks_uri
      }
      env {
        name  = "OIDC_ISSUER"
        value = var.oidc_issuer
      }
      env {
        name  = "OIDC_AUDIENCE"
        value = var.oidc_audience
      }
      env {
        name  = "AUTO_PROVISION_DEV"
        value = "true"
      }
      env {
        name  = "AUDIT_PROFILE"
        value = "compliance_strict"
      }
      env {
        name  = "BRIDGE_TRUST_FORWARDED_HOST"
        value = "true"
      }

      dynamic "env" {
        for_each = each.key == "aws-eventbridge" ? [
          {
            name  = "EVENTARC_BUS_NAME"
            value = google_eventarc_message_bus.cohort.message_bus_id
          },
          {
            name  = "DEFAULT_MESSAGE_BUS"
            value = google_eventarc_message_bus.cohort.message_bus_id
          },
        ] : []
        content {
          name  = env.value.name
          value = env.value.value
        }
      }

      dynamic "env" {
        for_each = each.key == "aws-kinesis" ? [1] : []
        content {
          name  = "KINESIS_ITERATOR_HMAC_KEY"
          value = sha256("kinesis-hmac-${var.run_id}")
        }
      }

      dynamic "env" {
        for_each = each.key == "azure-blob-storage" ? [1] : []
        content {
          name  = "AZURE_STORAGE_ACCOUNT"
          value = "e2e"
        }
      }
    }
  }
}

resource "google_cloud_run_v2_service_iam_member" "runner_invoker" {
  for_each = var.active_bridges

  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.bridge[each.key].name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${var.ci_train_sa_email}"
}

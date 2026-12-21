mock_provider "google" {}

variables {
  project_id             = "gcp-migration-bridges-ci"
  region                 = "us-central1"
  run_id                 = "gh-46552121938-1"
  expires_epoch          = 1796080000
  image_tag              = "a4956ad6bb08c703d3d74f021c6c12a3977a940c"
  ci_train_sa_email      = "ci-train-runner@gcp-migration-bridges-ci.iam.gserviceaccount.com"
  sts_session_kms_key_id = "projects/gcp-migration-bridges-ci/locations/us-central1/keyRings/bridge-ci-persistent-ring/cryptoKeys/bridge-sts-session-aead"
  cohort_test_kms_key_id = "projects/gcp-migration-bridges-ci/locations/us-central1/keyRings/bridge-ci-persistent-ring/cryptoKeys/bridge-cohort-test-key"
  federated_pool_id      = "projects/123456789012/locations/global/workloadIdentityPools/bridge-federated-test-pool"
}

run "default_ephemeral_stack_without_bigtable" {
  command = apply

  assert {
    condition     = output.expires_epoch == 1796080000 && tonumber(google_spanner_instance.shared.labels["expires_epoch"]) == 1796080000
    error_message = "expires_epoch must be numeric and propagated into resource labels."
  }

  assert {
    condition = (
      google_spanner_instance.shared.labels["ci_ephemeral"] == "true" &&
      google_storage_bucket.cohort.labels["ci_ephemeral"] == "true" &&
      google_pubsub_topic.standard.labels["ci_ephemeral"] == "true" &&
      google_pubsub_topic.fifo.labels["ci_ephemeral"] == "true" &&
      google_pubsub_subscription.standard.labels["ci_ephemeral"] == "true" &&
      google_pubsub_subscription.fifo.labels["ci_ephemeral"] == "true" &&
      google_secret_manager_secret.cohort.labels["ci_ephemeral"] == "true" &&
      google_eventarc_message_bus.cohort.labels["ci_ephemeral"] == "true" &&
      alltrue([for s in values(google_cloud_run_v2_service.bridge) : s.labels["ci_ephemeral"] == "true" && s.template[0].labels["ci_ephemeral"] == "true"])
    )
    error_message = "All label-supporting ephemeral resources must carry ci_ephemeral = \"true\"."
  }

  assert {
    condition     = google_spanner_instance.shared.processing_units == 100 && length(google_spanner_instance.shared.display_name) >= 4 && length(google_spanner_instance.shared.display_name) <= 30
    error_message = "Shared Spanner instance must enforce the 100 PU cap and 4..30 char display_name."
  }

  assert {
    condition     = google_spanner_database.ddb.name == "bridge_documents" && google_spanner_database.ddb.deletion_protection == false && strcontains(google_spanner_database.ddb.ddl[0], "fields_json JSON NOT NULL")
    error_message = "Spanner database must be bridge_documents with fields_json DDL matching nosqlstore/spanner.go."
  }

  assert {
    condition     = length(google_bigtable_instance.ephemeral) == 0 && length(google_bigtable_table.kv) == 0 && output.bigtable_instance_name == null
    error_message = "Bigtable must default to 0 instances when enable_bigtable = false."
  }

  assert {
    condition     = google_firestore_database.cohort.name == "cohort-gh-46552121938-1" && google_firestore_database.cohort.type == "FIRESTORE_NATIVE" && google_firestore_database.cohort.deletion_policy == "DELETE"
    error_message = "Firestore DB must be ephemeral named FIRESTORE_NATIVE with deletion_policy = DELETE."
  }

  assert {
    condition     = google_pubsub_subscription.fifo.enable_message_ordering == true && google_storage_bucket.cohort.force_destroy == true
    error_message = "FIFO subscription must enable message ordering and GCS bucket must set force_destroy = true."
  }

  assert {
    condition     = length(google_cloud_run_v2_service.bridge) == 15 && length(google_cloud_run_v2_service_iam_member.runner_invoker) == 15
    error_message = "Default deployment must provision all 15 bridges and 15 runner_invoker IAM bindings."
  }

  assert {
    condition = alltrue([
      for k, binding in google_cloud_run_v2_service_iam_member.runner_invoker :
      binding.role == "roles/run.invoker" &&
      binding.member == "serviceAccount:ci-train-runner@gcp-migration-bridges-ci.iam.gserviceaccount.com" &&
      binding.member != "allUsers"
    ])
    error_message = "Cloud Run IAM must grant roles/run.invoker strictly to ci_train_sa_email and never allUsers."
  }

  assert {
    condition = alltrue([
      for k, svc in google_cloud_run_v2_service.bridge :
      !endswith(svc.template[0].containers[0].image, ":latest") &&
      svc.template[0].service_account == "ci-train-runner@gcp-migration-bridges-ci.iam.gserviceaccount.com" &&
      svc.deletion_protection == false
    ])
    error_message = "Cloud Run services must never use :latest image tags and must run as ci_train_sa_email."
  }

  assert {
    condition     = google_secret_manager_secret_version.cohort.secret == google_secret_manager_secret.cohort.id && google_secret_manager_secret_version.cohort.secret_data == "{\"cohort\":\"layer3\",\"api_key\":\"cohort-initial-secret\"}"
    error_message = "Secret Manager secret must include an initial secret version payload."
  }

  assert {
    condition = alltrue([
      for k, svc in google_cloud_run_v2_service.bridge :
      anytrue([for e in svc.template[0].containers[0].env : e.name == "OIDC_JWKS_JSON"])
    ])
    error_message = "All Cloud Run services must declare the OIDC_JWKS_JSON environment variable."
  }

  assert {
    condition = alltrue([
      for k, svc in google_cloud_run_v2_service.bridge :
      anytrue([for e in svc.template[0].containers[0].env : e.name == "BRIDGE_TRUST_FORWARDED_HOST" && e.value == "true"])
    ])
    error_message = "All Cloud Run services must set BRIDGE_TRUST_FORWARDED_HOST = \"true\" for authenticated proxy SigV4 verification."
  }

  assert {
    condition = (
      anytrue([for e in google_cloud_run_v2_service.bridge["aws-eventbridge"].template[0].containers[0].env : e.name == "EVENTARC_BUS_NAME" && e.value == google_eventarc_message_bus.cohort.message_bus_id]) &&
      anytrue([for e in google_cloud_run_v2_service.bridge["aws-eventbridge"].template[0].containers[0].env : e.name == "DEFAULT_MESSAGE_BUS" && e.value == google_eventarc_message_bus.cohort.message_bus_id]) &&
      output.eventarc_message_bus_id == google_eventarc_message_bus.cohort.message_bus_id &&
      output.service_names["aws-sqs-sns"] == google_cloud_run_v2_service.bridge["aws-sqs-sns"].name &&
      !anytrue([for e in google_cloud_run_v2_service.bridge["genai-bedrock-aoai"].template[0].containers[0].env : e.name == "VERTEX_FORCE_GEMINI_TRANSLATION"])
    )
    error_message = "aws-eventbridge must receive EVENTARC_BUS_NAME and DEFAULT_MESSAGE_BUS, genai-bedrock-aoai must not set removed VERTEX_FORCE_GEMINI_TRANSLATION, and outputs must export eventarc_message_bus_id and service_names."
  }

  assert {
    condition = alltrue([
      for k, svc in google_cloud_run_v2_service.bridge : (
        contains(["aws-sqs-sns", "azure-servicebus-queues", "aws-kinesis", "azure-eventhubs", "azure-eventgrid"], k)
        ? svc.template[0].containers[0].resources[0].cpu_idle == false
        : svc.template[0].containers[0].resources[0].cpu_idle == true
      )
    ])
    error_message = "Streaming/Pub/Sub lease bridges (including azure-eventgrid) must set cpu_idle = false, and all others true."
  }

  assert {
    condition = alltrue([
      for k, svc in google_cloud_run_v2_service.bridge :
      svc.template[0].scaling[0].max_instance_count == 1
    ])
    error_message = "All cohort Cloud Run bridge services must pin max_instance_count = 1 to preserve process-local state across multi-step E2E probes."
  }

  assert {
    condition = anytrue([
      for e in google_cloud_run_v2_service.bridge["aws-kinesis"].template[0].containers[0].env :
      e.name == "KINESIS_ITERATOR_HMAC_KEY" && e.value == sha256("kinesis-hmac-${var.run_id}")
    ])
    error_message = "aws-kinesis must set deterministic KINESIS_ITERATOR_HMAC_KEY derived from var.run_id."
  }

  assert {
    condition = (
      google_storage_bucket_iam_member.cohort_bucket_object_admin.bucket == google_storage_bucket.cohort.name &&
      google_storage_bucket_iam_member.cohort_bucket_object_admin.role == "roles/storage.objectAdmin" &&
      google_storage_bucket_iam_member.cohort_bucket_object_admin.member == "serviceAccount:${var.ci_train_sa_email}"
    )
    error_message = "Cohort GCS bucket must grant roles/storage.objectAdmin to ci_train_sa_email."
  }

  assert {
    condition = (
      anytrue([
        for e in google_cloud_run_v2_service.bridge["aws-dynamodb"].template[0].containers[0].env : (
          jsondecode(e.value)[0].name == "cohort_orders_${replace(var.run_id, "-", "_")}" &&
          jsondecode(e.value)[0].pk.name == "PK" &&
          jsondecode(e.value)[0].sk.name == "SK" &&
          jsondecode(e.value)[0].gsis.GSI1.isGsi == true &&
          jsondecode(e.value)[0].streamEnabled == true
        ) if e.name == "BRIDGE_DDB_TABLES_JSON"
      ]) &&
      !anytrue([for e in google_cloud_run_v2_service.bridge["aws-dynamodb"].template[0].containers[0].env : e.name == "E2E_DDB_TABLE"]) &&
      !anytrue([for e in google_cloud_run_v2_service.bridge["aws-s3-advanced"].template[0].containers[0].env : e.name == "BRIDGE_DDB_TABLES_JSON" || e.name == "E2E_DDB_TABLE"])
    )
    error_message = "aws-dynamodb must declare cohort_orders_<run_id_underscored> via BRIDGE_DDB_TABLES_JSON (and never set E2E_DDB_TABLE)."
  }

  assert {
    condition = (
      anytrue([
        for e in google_cloud_run_v2_service.bridge["azure-cosmos-nosql"].template[0].containers[0].env : (
          jsondecode(e.value).databases.cohortdb.containers.orders.partitionKeyPaths == ["/pk"] &&
          contains(jsondecode(e.value).tables, "vectable")
        ) if e.name == "BRIDGE_COSMOS_CATALOG_JSON"
      ]) &&
      !anytrue([for e in google_cloud_run_v2_service.bridge["aws-s3-advanced"].template[0].containers[0].env : e.name == "BRIDGE_COSMOS_CATALOG_JSON"])
    )
    error_message = "azure-cosmos-nosql must pre-seed cohortdb/orders (/pk) and vectable via BRIDGE_COSMOS_CATALOG_JSON."
  }

  assert {
    condition = (
      anytrue([for e in google_cloud_run_v2_service.bridge["azure-blob-storage"].template[0].containers[0].env : e.name == "AZURE_STORAGE_ACCOUNT" && e.value == "e2e"]) &&
      !anytrue([for e in google_cloud_run_v2_service.bridge["aws-s3-advanced"].template[0].containers[0].env : e.name == "AZURE_STORAGE_ACCOUNT"])
    )
    error_message = "azure-blob-storage must set AZURE_STORAGE_ACCOUNT = \"e2e\"."
  }
}

run "oidc_jwks_json_propagated" {
  command = apply

  variables {
    oidc_jwks_json = "{\"keys\":[{\"kty\":\"RSA\",\"kid\":\"cohort-k1\"}]}"
    oidc_issuer    = "https://cohort.e2e.local"
    oidc_audience  = "cloud-migration-bridges"
  }

  assert {
    condition = alltrue([
      for k, svc in google_cloud_run_v2_service.bridge :
      anytrue([for e in svc.template[0].containers[0].env : e.name == "OIDC_JWKS_JSON" && e.value == "{\"keys\":[{\"kty\":\"RSA\",\"kid\":\"cohort-k1\"}]}"]) &&
      anytrue([for e in svc.template[0].containers[0].env : e.name == "OIDC_ISSUER" && e.value == "https://cohort.e2e.local"]) &&
      anytrue([for e in svc.template[0].containers[0].env : e.name == "OIDC_AUDIENCE" && e.value == "cloud-migration-bridges"])
    ])
    error_message = "OIDC_JWKS_JSON, OIDC_ISSUER, and OIDC_AUDIENCE must propagate to all Cloud Run bridge containers."
  }
}

run "enable_bigtable_c12_window" {
  command = apply

  variables {
    enable_bigtable = true
  }

  assert {
    condition     = length(google_bigtable_instance.ephemeral) == 1 && google_bigtable_instance.ephemeral[0].cluster[0].num_nodes == 1 && google_bigtable_instance.ephemeral[0].deletion_protection == false && google_bigtable_instance.ephemeral[0].labels["ci_ephemeral"] == "true"
    error_message = "enable_bigtable = true must create exactly one 1-node ephemeral Bigtable instance."
  }

  assert {
    condition     = length(google_bigtable_table.kv) == 1 && google_bigtable_table.kv[0].name == "bridge_kv" && anytrue([for cf in google_bigtable_table.kv[0].column_family : cf.family == "d"])
    error_message = "Bigtable table must be named bridge_kv with column family d."
  }
}

run "max_length_run_id_constraints" {
  command = apply

  variables {
    run_id          = "gh-12345678901234567890123456-99"
    enable_bigtable = true
  }

  assert {
    condition     = length(google_spanner_instance.shared.display_name) >= 4 && length(google_spanner_instance.shared.display_name) <= 30 && length(google_spanner_instance.shared.name) >= 2 && length(google_spanner_instance.shared.name) <= 63
    error_message = "Spanner display_name (4..30) and name (2..63) must satisfy GCP constraints for max-length run_id."
  }

  assert {
    condition     = length(google_bigtable_instance.ephemeral[0].name) >= 6 && length(google_bigtable_instance.ephemeral[0].name) <= 33 && length(google_bigtable_instance.ephemeral[0].cluster[0].cluster_id) >= 6 && length(google_bigtable_instance.ephemeral[0].cluster[0].cluster_id) <= 30
    error_message = "Bigtable instance name (6..33) and cluster_id (6..30) must satisfy GCP constraints for max-length run_id."
  }

  assert {
    condition     = length(google_storage_bucket.cohort.name) <= 63 && length(google_firestore_database.cohort.name) <= 63
    error_message = "GCS bucket and Firestore database names must be <= 63 chars."
  }

  assert {
    condition     = alltrue([for s in values(google_cloud_run_v2_service.bridge) : length(s.name) <= 49]) && alltrue([for v in values(google_spanner_instance.shared.labels) : length(v) <= 63])
    error_message = "All Cloud Run service names must be <= 49 chars and all label values must be <= 63 chars."
  }

  assert {
    condition = (
      anytrue([for e in google_cloud_run_v2_service.bridge["aws-eventbridge"].template[0].containers[0].env : e.name == "EVENTARC_BUS_NAME" && e.value == google_eventarc_message_bus.cohort.message_bus_id]) &&
      anytrue([for e in google_cloud_run_v2_service.bridge["aws-eventbridge"].template[0].containers[0].env : e.name == "DEFAULT_MESSAGE_BUS" && e.value == google_eventarc_message_bus.cohort.message_bus_id])
    )
    error_message = "aws-eventbridge must receive EVENTARC_BUS_NAME and DEFAULT_MESSAGE_BUS for max-length run_id."
  }

  assert {
    condition = alltrue([
      for k, svc in google_cloud_run_v2_service.bridge : (
        contains(["aws-dynamodb", "azure-cosmos-nosql"], k)
        ? (
          anytrue([for e in svc.template[0].containers[0].env : e.name == "BACKEND_PROFILE" && e.value == "BIGTABLE"]) &&
          anytrue([for e in svc.template[0].containers[0].env : e.name == "BIGTABLE_INSTANCE_ID" && e.value == google_bigtable_instance.ephemeral[0].name]) &&
          anytrue([for e in svc.template[0].containers[0].env : e.name == "BIGTABLE_TABLE_NAME" && e.value == "bridge_kv"])
        )
        : (
          anytrue([for e in svc.template[0].containers[0].env : e.name == "BACKEND_PROFILE" && e.value == "FIRESTORE_ENTERPRISE"]) &&
          anytrue([for e in svc.template[0].containers[0].env : e.name == "BIGTABLE_INSTANCE_ID" && e.value == ""]) &&
          anytrue([for e in svc.template[0].containers[0].env : e.name == "BIGTABLE_TABLE_NAME" && e.value == ""])
        )
      )
    ])
    error_message = "BACKEND_PROFILE and BIGTABLE_* must change only on aws-dynamodb and azure-cosmos-nosql when enable_bigtable = true."
  }
}

run "nosql_backend_profile_scoped_to_nosql_bridges" {
  command = apply

  variables {
    enable_bigtable       = false
    nosql_backend_profile = "BIGTABLE"
  }

  assert {
    condition = alltrue([
      for k, svc in google_cloud_run_v2_service.bridge : (
        contains(["aws-dynamodb", "azure-cosmos-nosql"], k)
        ? anytrue([for e in svc.template[0].containers[0].env : e.name == "BACKEND_PROFILE" && e.value == "BIGTABLE"])
        : anytrue([for e in svc.template[0].containers[0].env : e.name == "BACKEND_PROFILE" && e.value == "FIRESTORE_ENTERPRISE"])
      )
    ])
    error_message = "Non-NoSQL services must keep BACKEND_PROFILE=FIRESTORE_ENTERPRISE when nosql_backend_profile = BIGTABLE."
  }
}

run "workflows_sfn_task_token_secret_scoped" {
  command = plan

  assert {
    condition = alltrue([
      for k, svc in google_cloud_run_v2_service.bridge : (
        k == "workflows-stepfunctions"
        ? anytrue([for e in svc.template[0].containers[0].env : e.name == "SFN_TASK_TOKEN_SECRET" && length(e.value) >= 32])
        : !anytrue([for e in svc.template[0].containers[0].env : e.name == "SFN_TASK_TOKEN_SECRET"])
      )
    ])
    error_message = "SFN_TASK_TOKEN_SECRET (>= 32 bytes) must be set only on workflows-stepfunctions."
  }
}

run "reject_latest_image_tag" {
  command = plan

  variables {
    image_tag = "latest"
  }

  expect_failures = [
    var.image_tag,
  ]
}

run "reject_non_positive_expires_epoch" {
  command = plan

  variables {
    expires_epoch = 0
  }

  expect_failures = [
    var.expires_epoch,
  ]
}

run "reject_invalid_run_id" {
  command = plan

  variables {
    run_id = "BAD_RUN_ID"
  }

  expect_failures = [
    var.run_id,
  ]
}

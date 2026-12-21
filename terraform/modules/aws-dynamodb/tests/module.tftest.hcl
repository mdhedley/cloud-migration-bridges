mock_provider "google" {
  mock_resource "google_logging_project_sink" {
    defaults = {
      writer_identity = "serviceAccount:service-123456789012@gcp-sa-logging.iam.gserviceaccount.com"
    }
  }
}

run "firestore_sidecar_with_gsi_ttl_and_iam" {
  command = apply

  variables {
    project_id                = "test-proj-01"
    region                    = "us-central1"
    name_prefix               = "orders"
    backend_profile           = "firestore-native"
    firestore_database_id     = "orders-db"
    create_firestore_database = true
    workload_sa_email         = "orders-sa@test-proj-01.iam.gserviceaccount.com"
    tables = [
      {
        name           = "Orders"
        hash_key       = "PK"
        range_key      = "SK"
        ttl_attribute  = "ttl"
        stream_enabled = true
        global_secondary_indexes = [
          { name = "GSI1", hash_key = "GSI1PK", range_key = "GSI1SK" }
        ]
      }
    ]
  }

  assert {
    condition     = output.cloud_run_sidecar_container.ports.container_port == 8081
    error_message = "aws-dynamodb sidecar must listen on canonical D-5 port 8081."
  }

  assert {
    condition     = output.app_env_vars["AWS_ENDPOINT_URL_DYNAMODB"] == "http://127.0.0.1:8081" && output.app_env_vars["AWS_ENDPOINT_URL_DYNAMODB_STREAMS"] == "http://127.0.0.1:8081"
    error_message = "Must emit AWS_ENDPOINT_URL_DYNAMODB and AWS_ENDPOINT_URL_DYNAMODB_STREAMS."
  }

  assert {
    condition     = google_project_iam_member.firestore_user[0].role == "roles/datastore.user"
    error_message = "Must grant least-privilege roles/datastore.user, never roles/datastore.owner."
  }

  assert {
    condition     = strcontains(google_project_iam_member.firestore_user[0].condition[0].expression, "databases/orders-db/") && strcontains(google_project_iam_member.firestore_user[0].condition[0].expression, "resource.name == ")
    error_message = "Firestore IAM condition must match exact DB path or trailing slash."
  }

  assert {
    condition     = contains(keys(output.gcp_resource_ids), "firestore_database") && contains(keys(output.gcp_resource_ids), "audit_log_bucket")
    error_message = "gcp_resource_ids must expose firestore_database and audit_log_bucket."
  }
}

run "existing_non_default_firestore_db_not_created" {
  command = apply

  variables {
    project_id                = "test-proj-01"
    region                    = "us-central1"
    name_prefix               = "existing"
    backend_profile           = "firestore-native"
    firestore_database_id     = "existing-orders-db"
    create_firestore_database = false
  }

  assert {
    condition     = length(google_firestore_database.this) == 0
    error_message = "Must not create google_firestore_database when create_firestore_database is false."
  }
}

run "spanner_cloud_run_internal" {
  command = apply

  variables {
    project_id          = "test-proj-01"
    region              = "us-central1"
    name_prefix         = "ledger"
    deployment_topology = "cloud_run_internal"
    vpc_network_id      = "projects/test-proj-01/global/networks/vpc-main"
    backend_profile     = "cloud-spanner"
    workload_sa_email   = "ledger-sa@test-proj-01.iam.gserviceaccount.com"
  }

  assert {
    condition     = output.internal_service_uri != null && output.cloud_run_sidecar_container == null
    error_message = "cloud_run_internal must output internal_service_uri and null sidecar."
  }

  assert {
    condition     = strcontains(google_spanner_database.this[0].ddl[0], "CREATE TABLE bridge_documents") && strcontains(google_spanner_database.this[0].ddl[0], "fields_json JSON NOT NULL") && !strcontains(google_spanner_database.this[0].ddl[0], "payload JSON NOT NULL")
    error_message = "Expected nosqlstore-aligned Spanner bridge_documents DDL with fields_json JSON NOT NULL."
  }

  assert {
    condition     = google_spanner_database_iam_member.spanner_user[0].role == "roles/spanner.databaseUser"
    error_message = "Spanner must grant least-privilege roles/spanner.databaseUser."
  }

  assert {
    condition     = output.gcp_resource_ids["spanner_instance"] == "projects/test-proj-01/instances/ledger-ddb-spanner" && output.gcp_resource_ids["spanner_database"] == "projects/test-proj-01/instances/ledger-ddb-spanner/databases/ledger_ddb"
    error_message = "Spanner gcp_resource_ids must use full canonical projects/<proj>/instances/<inst>[/databases/<db>] paths."
  }
}

run "bigtable_profile_and_resources_only_stage2" {
  command = apply

  variables {
    project_id          = "test-proj-01"
    region              = "europe-west1"
    name_prefix         = "kv"
    deployment_topology = "resources_only"
    backend_profile     = "cloud-bigtable"
    bigtable_zone       = "europe-west1-b"
    workload_sa_email   = "kv-sa@test-proj-01.iam.gserviceaccount.com"
  }

  assert {
    condition     = output.stage2_sdk_config.bridge_slug == "aws-dynamodb" && output.stage2_sdk_config.backend_profile == "cloud-bigtable"
    error_message = "resources_only must emit stage2_sdk_config with backend_profile."
  }

  assert {
    condition     = google_bigtable_instance.this[0].cluster[0].zone == "europe-west1-b"
    error_message = "Bigtable cluster must honor bigtable_zone override."
  }

  assert {
    condition     = google_bigtable_table_iam_member.bigtable_user[0].role == "roles/bigtable.user"
    error_message = "Bigtable must grant least-privilege roles/bigtable.user."
  }
}

run "reject_passthrough_with_cloud_run_internal" {
  command = plan

  variables {
    workload_sa_email   = "app@test-proj-01.iam.gserviceaccount.com"
    project_id          = "test-proj-01"
    region              = "us-central1"
    deployment_topology = "cloud_run_internal"
    auth_mode           = "WORKLOAD_PASSTHROUGH"
    vpc_network_id      = "projects/test-proj-01/global/networks/vpc-main"
  }

  expect_failures = [
    var.auth_mode,
  ]
}


run "table_without_ttl_attribute_plans_cleanly" {
  command = plan

  variables {
    project_id          = "cmb-test-project"
    region              = "us-central1"
    name_prefix         = "orders-nottl"
    deployment_topology = "resources_only"
    backend_profile     = "firestore-native"
    tables = [
      {
        name      = "OrdersNoTTL"
        hash_key  = "PK"
        range_key = "SK"
      }
    ]
  }

  assert {
    condition     = contains(keys(output.stage2_sdk_config.extra), "tables_json")
    error_message = "Tables with default null ttl_attribute must plan cleanly without crashing coalesce()."
  }
}

mock_provider "google" {}

variables {
  project_id = "demo-cosmos-proj"
  region     = "us-central1"
}

run "empty_defaults_zero_ddl_and_canonical_outputs" {
  command = plan

  assert {
    condition     = output.app_env_vars["COSMOS_ENDPOINT"] == "http://127.0.0.1:8082"
    error_message = "Expected default COSMOS_ENDPOINT on port 8082."
  }

  assert {
    condition     = output.app_env_vars["AZURE_STORAGE_TABLE_ENDPOINT"] == "http://127.0.0.1:8082/bridge"
    error_message = "Expected AZURE_STORAGE_TABLE_ENDPOINT on /bridge."
  }

  assert {
    condition     = output.cloud_run_sidecar_container != null && output.k8s_native_sidecar_spec != null
    error_message = "Expected sidecar specs under default sidecar_spec topology."
  }

  assert {
    condition     = output.internal_service_uri == null
    error_message = "Expected null internal_service_uri for sidecar_spec."
  }

  assert {
    condition     = output.bridge_env_vars["BACKEND_PROFILE"] == "firestore-native"
    error_message = "Expected default BACKEND_PROFILE=firestore-native."
  }

  assert {
    condition     = length(google_firestore_field.ttl) == 0 && length(google_firestore_database.this) == 0
    error_message = "Expected zero Firestore DDL resources with empty defaults."
  }
}

run "firestore_exact_collection_ttl_and_least_privilege_iam" {
  command = plan

  variables {
    workload_sa_email         = "app@demo-cosmos-proj.iam.gserviceaccount.com"
    create_firestore_database = true
    databases = {
      shop = {
        orders = {
          partition_key_paths = ["/pk"]
          default_ttl         = 3600
          composite_indexes = [
            {
              fields = [
                { field_path = "pk", order = "ASCENDING" },
                { field_path = "total", order = "DESCENDING" },
              ]
            }
          ]
        }
      }
    }
    tables = ["vectable"]
  }

  assert {
    condition     = contains(keys(google_firestore_field.ttl), "orders") && !contains(keys(google_firestore_field.ttl), "shop__orders")
    error_message = "Expected exact Firestore collection name 'orders' (never 'shop__orders')."
  }

  assert {
    condition     = contains(keys(google_firestore_field.ttl), "vectable")
    error_message = "Expected Firestore TTL field on table collection 'vectable'."
  }

  assert {
    condition = (
      google_project_iam_member.firestore_user[0].role == "roles/datastore.user" &&
      strcontains(google_project_iam_member.firestore_user[0].condition[0].expression, "projects/demo-cosmos-proj/databases/(default)")
    )
    error_message = "Expected database-scoped least-privilege roles/datastore.user binding."
  }

  assert {
    condition     = output.stage2_sdk_config.extra.firestore_database_id == "(default)"
    error_message = "Expected Stage 2 config extra metadata."
  }
}

run "cloud_spanner_and_cloud_run_internal_overflow_reject" {
  command = plan

  variables {
    deployment_topology      = "cloud_run_internal"
    auth_mode                = "FEDERATED_PRINCIPAL"
    vpc_network_id           = "projects/demo-cosmos-proj/global/networks/default"
    backend_profile          = "cloud-spanner"
    large_item_overflow_mode = "REJECT_413"
    workload_sa_email        = "app@demo-cosmos-proj.iam.gserviceaccount.com"
    databases = {
      shop = {
        orders = { partition_key_paths = ["/pk"] }
      }
    }
  }

  assert {
    condition     = output.internal_service_uri != null
    error_message = "Expected deterministic internal_service_uri for cloud_run_internal."
  }

  assert {
    condition     = output.bridge_env_vars["LARGE_ITEM_OVERFLOW_MODE"] == "REJECT_413"
    error_message = "Expected REJECT_413 env var wired."
  }

  assert {
    condition     = output.bridge_env_vars["BACKEND_PROFILE"] == "cloud-spanner" && output.bridge_env_vars["SPANNER_INSTANCE_ID"] != "" && output.bridge_env_vars["SPANNER_DATABASE_ID"] == "cosmos-nosql"
    error_message = "Expected cloud-spanner BACKEND_PROFILE, SPANNER_INSTANCE_ID, and SPANNER_DATABASE_ID env vars."
  }

  assert {
    condition     = strcontains(google_spanner_database.this[0].ddl[0], "CREATE TABLE bridge_documents") && strcontains(google_spanner_database.this[0].ddl[0], "fields_json JSON NOT NULL") && !strcontains(google_spanner_database.this[0].ddl[0], "payload JSON NOT NULL")
    error_message = "Expected nosqlstore-aligned Spanner bridge_documents DDL with fields_json JSON NOT NULL."
  }

  assert {
    condition     = google_spanner_database_iam_member.spanner_user[0].role == "roles/spanner.databaseUser"
    error_message = "Expected least-privilege roles/spanner.databaseUser binding."
  }
}

run "cloud_bigtable_backend_creates_bridge_kv_table" {
  command = plan

  variables {
    backend_profile   = "cloud-bigtable"
    workload_sa_email = "app@demo-cosmos-proj.iam.gserviceaccount.com"
    databases = {
      shop = {
        orders = { partition_key_paths = ["/pk"] }
      }
    }
    tables = ["vectable"]
  }

  assert {
    condition     = length(google_bigtable_table.this) == 1 && google_bigtable_table.this[0].name == "bridge_kv"
    error_message = "Expected nosqlstore-aligned Bigtable table named bridge_kv."
  }

  assert {
    condition     = anytrue([for cf in google_bigtable_table.this[0].column_family : cf.family == "d"])
    error_message = "Expected Bigtable column family 'd'."
  }

  assert {
    condition     = output.bridge_env_vars["BACKEND_PROFILE"] == "cloud-bigtable" && output.bridge_env_vars["BIGTABLE_INSTANCE_ID"] != "" && output.bridge_env_vars["BIGTABLE_TABLE_NAME"] == "bridge_kv"
    error_message = "Expected cloud-bigtable BACKEND_PROFILE, BIGTABLE_INSTANCE_ID, and BIGTABLE_TABLE_NAME env vars."
  }

  assert {
    condition     = google_bigtable_table_iam_member.bigtable_user[0].role == "roles/bigtable.user" && google_bigtable_table_iam_member.bigtable_user[0].table == "bridge_kv"
    error_message = "Expected table-scoped least-privilege roles/bigtable.user binding on bridge_kv."
  }
}

run "reject_passthrough_with_cloud_run_internal" {
  command = plan

  variables {
    workload_sa_email   = "app@demo-cosmos-proj.iam.gserviceaccount.com"
    deployment_topology = "cloud_run_internal"
    auth_mode           = "WORKLOAD_PASSTHROUGH"
    vpc_network_id      = "projects/demo-cosmos-proj/global/networks/default"
  }

  expect_failures = [var.auth_mode]
}

run "reject_latest_bridge_image_tag" {
  command = plan

  variables {
    bridge_image_tag = "latest"
  }

  expect_failures = [var.bridge_image_tag]
}

run "deletion_protection_and_forwarded_inputs" {
  command = plan

  variables {
    create_firestore_database = true
    auto_provision_dev        = false
    deletion_protection       = null
    workload_identity_pool_id = "projects/123456789012/locations/global/workloadIdentityPools/pool"
    vpc_subnetwork_id         = "projects/demo-cosmos-proj/regions/us-central1/subnetworks/bridge"
    enable_workload_iam       = false
  }

  assert {
    condition     = google_firestore_database.this[0].delete_protection_state == "DELETE_PROTECTION_ENABLED" && google_firestore_database.this[0].deletion_policy == "ABANDON"
    error_message = "Expected Firestore deletion protection enabled by default in production."
  }

  assert {
    condition     = length(google_project_iam_member.firestore_user) == 0
    error_message = "enable_workload_iam = false must skip Firestore IAM binding."
  }
}

run "deletion_protection_explicit_false_allows_destroy" {
  command = plan

  variables {
    create_firestore_database = true
    auto_provision_dev        = false
    deletion_protection       = false
  }

  assert {
    condition     = google_firestore_database.this[0].delete_protection_state == "DELETE_PROTECTION_DISABLED" && google_firestore_database.this[0].deletion_policy == "DELETE"
    error_message = "Explicit deletion_protection = false must disable Firestore deletion protection."
  }
}

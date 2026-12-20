mock_provider "google" {}

run "sidecar_spec_buckets_staging_lifecycle_and_cmek" {
  command = plan

  variables {
    project_id             = "demo-migration-proj"
    region                 = "us-central1"
    name_prefix            = "media"
    deployment_topology    = "sidecar_spec"
    auth_mode              = "FEDERATED_PRINCIPAL"
    audit_profile          = "mutations_and_denials"
    sts_session_kms_key_id = "projects/demo-migration-proj/locations/us-central1/keyRings/ring/cryptoKeys/sts"
    cmek_kms_key_id        = "projects/demo-migration-proj/locations/us-central1/keyRings/ring/cryptoKeys/cmek"
    storage_account_name   = "mediastore1"
    labels = {
      env = "prod"
    }

    containers = [
      {
        name                 = "uploads"
        versioning_enabled   = true
        staging_cleanup_days = 3
      }
    ]
  }

  assert {
    condition     = output.cloud_run_sidecar_container.ports.container_port == 8089
    error_message = "Expected sidecar container port 8089."
  }

  assert {
    condition     = output.app_env_vars["AZURE_STORAGE_BLOB_ENDPOINT"] == "http://127.0.0.1:8089" && can(regex("BlobEndpoint=http://127.0.0.1:8089/mediastore1", output.app_env_vars["AZURE_STORAGE_CONNECTION_STRING"]))
    error_message = "Expected loopback AZURE_STORAGE_BLOB_ENDPOINT and AZURE_STORAGE_CONNECTION_STRING."
  }

  assert {
    condition     = google_storage_bucket.container["uploads"].public_access_prevention == "enforced" && google_storage_bucket.container["uploads"].uniform_bucket_level_access == true
    error_message = "Expected enforced public access prevention and uniform bucket-level access."
  }

  assert {
    condition     = length(google_storage_bucket.container["uploads"].lifecycle_rule) == 1 && one(one(google_storage_bucket.container["uploads"].lifecycle_rule).condition).matches_prefix[0] == "_bridge_staging/"
    error_message = "Expected _bridge_staging/ lifecycle cleanup rule."
  }

  assert {
    condition     = one(google_storage_bucket.container["uploads"].encryption).default_kms_key_name == "projects/demo-migration-proj/locations/us-central1/keyRings/ring/cryptoKeys/cmek"
    error_message = "Expected CMEK default_kms_key_name wiring on GCS bucket."
  }

  assert {
    condition     = output.bridge_env_vars["AZURE_STORAGE_ACCOUNT"] == "mediastore1" && output.bridge_env_vars["ENABLE_PAGEBLOB_PROFILE"] == "false" && output.app_container_depends_on == tolist(["bridge-azure-blob-storage"]) && output.k8s_termination_grace_period_seconds == 30
    error_message = "Expected explicit AZURE_STORAGE_ACCOUNT=mediastore1, default ENABLE_PAGEBLOB_PROFILE=false, and F36 sidecar lifecycle outputs."
  }

  assert {
    condition     = google_storage_bucket.container["uploads"].labels["env"] == "prod" && google_storage_bucket.container["uploads"].labels["managed-by"] == "cloud-migration-bridges" && google_storage_bucket.container["uploads"].labels["bridge-slug"] == "azure-blob-storage"
    error_message = "Expected GCS container bucket labels to include merged effective_labels (user + managed governance labels)."
  }
}

run "reject_cloud_run_internal_with_workload_passthrough" {
  command = plan

  variables {
    workload_sa_email   = "app@demo-migration-proj.iam.gserviceaccount.com"
    project_id          = "demo-migration-proj"
    region              = "us-central1"
    deployment_topology = "cloud_run_internal"
    auth_mode           = "WORKLOAD_PASSTHROUGH"
    vpc_network_id      = "projects/demo-migration-proj/global/networks/vpc-main"
  }

  expect_failures = [
    var.auth_mode,
  ]
}

run "cloud_run_internal_with_resource_level_iam" {
  command = plan

  variables {
    project_id             = "demo-migration-proj"
    region                 = "us-central1"
    name_prefix            = "az"
    deployment_topology    = "cloud_run_internal"
    auth_mode              = "VERIFIED_HMAC_MAPPING"
    vpc_network_id         = "projects/demo-migration-proj/global/networks/vpc-main"
    workload_sa_email      = "app@demo-migration-proj.iam.gserviceaccount.com"
    sts_session_kms_key_id = "projects/demo-migration-proj/locations/us-central1/keyRings/ring/cryptoKeys/sts"
    cmek_kms_key_id        = "projects/demo-migration-proj/locations/us-central1/keyRings/ring/cryptoKeys/cmek"

    containers = [
      {
        name = "blobs"
      }
    ]
  }

  assert {
    condition     = output.internal_service_uri != null && output.bridge_env_vars["AZURE_BLOB_STAGING_PREFIX"] == "_bridge_staging/"
    error_message = "Expected internal_service_uri and AZURE_BLOB_STAGING_PREFIX."
  }

  assert {
    condition     = google_storage_bucket_iam_member.workload_object_user["blobs"].role == "roles/storage.objectAdmin" && google_storage_bucket_iam_member.workload_bucket_reader["blobs"].role == "roles/storage.bucketViewer"
    error_message = "Expected resource-level roles/storage.objectAdmin and roles/storage.bucketViewer."
  }

  assert {
    condition     = google_kms_crypto_key_iam_member.workload_cmek["projects/demo-migration-proj/locations/us-central1/keyRings/ring/cryptoKeys/cmek"].role == "roles/cloudkms.cryptoKeyEncrypterDecrypter"
    error_message = "Expected resource-level KMS encrypter/decrypter binding."
  }
}

run "enable_pageblob_profile_override" {
  command = plan

  variables {
    project_id              = "demo-migration-proj"
    region                  = "us-central1"
    enable_pageblob_profile = true
  }

  assert {
    condition     = output.bridge_env_vars["ENABLE_PAGEBLOB_PROFILE"] == "true"
    error_message = "Expected ENABLE_PAGEBLOB_PROFILE=true when enable_pageblob_profile is enabled."
  }
}

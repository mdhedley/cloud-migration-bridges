mock_provider "google" {}

run "sidecar_spec_object_lock_mpu_lifecycle_and_sts" {
  command = plan

  variables {
    project_id             = "demo-migration-proj"
    region                 = "us-central1"
    name_prefix            = "archive"
    deployment_topology    = "sidecar_spec"
    auth_mode              = "FEDERATED_PRINCIPAL"
    audit_profile          = "mutations_and_denials"
    sts_session_kms_key_id = "projects/demo-migration-proj/locations/us-central1/keyRings/ring/cryptoKeys/s3sts"
    labels = {
      env = "prod"
    }

    buckets = [
      {
        name                            = "worm-ledger"
        object_lock_enabled             = true
        default_retention_days          = 30
        default_retention_mode          = "COMPLIANCE"
        abort_incomplete_multipart_days = 5
      }
    ]
  }

  assert {
    condition     = output.cloud_run_sidecar_container.ports.container_port == 8090
    error_message = "Expected sidecar container port 8090."
  }

  assert {
    condition     = output.app_env_vars["AWS_ENDPOINT_URL_S3"] == "http://127.0.0.1:8090" && output.app_env_vars["AWS_ENDPOINT_URL_STS"] == "http://127.0.0.1:8090"
    error_message = "Expected loopback AWS_ENDPOINT_URL_S3 and AWS_ENDPOINT_URL_STS."
  }

  assert {
    condition     = one(google_storage_bucket.s3_bucket["worm-ledger"].versioning).enabled == true && google_storage_bucket.s3_bucket["worm-ledger"].enable_object_retention == true && length(google_storage_bucket.s3_bucket["worm-ledger"].retention_policy) == 0
    error_message = "Expected object_lock_enabled to enable versioning and per-object retention without attaching a bucket-wide retention_policy lock."
  }

  assert {
    condition     = length(google_storage_bucket.s3_bucket["worm-ledger"].lifecycle_rule) == 1 && one(one(google_storage_bucket.s3_bucket["worm-ledger"].lifecycle_rule).condition).age == 5
    error_message = "Expected _bridge_staging/ MPU lifecycle rule with 5-day expiry."
  }

  assert {
    condition     = output.bridge_env_vars["S3_UBLA_ENABLED"] == "true" && google_storage_bucket.s3_bucket["worm-ledger"].uniform_bucket_level_access == true && output.app_container_depends_on == tolist(["bridge-aws-s3-advanced"]) && output.k8s_termination_grace_period_seconds == 30
    error_message = "Expected default S3_UBLA_ENABLED=true, uniform_bucket_level_access=true, and F36 sidecar lifecycle outputs."
  }

  assert {
    condition     = google_storage_bucket.s3_bucket["worm-ledger"].labels["env"] == "prod" && google_storage_bucket.s3_bucket["worm-ledger"].labels["managed-by"] == "cloud-migration-bridges" && google_storage_bucket.s3_bucket["worm-ledger"].labels["bridge-slug"] == "aws-s3-advanced"
    error_message = "Expected GCS bucket labels to include merged effective_labels (user + managed governance labels)."
  }

  assert {
    condition     = length(google_storage_bucket.s3_bucket["worm-ledger"].encryption) == 0
    error_message = "Setting sts_session_kms_key_id alone must not encrypt GCS buckets without cmek_kms_key_id."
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
    project_id          = "demo-migration-proj"
    region              = "us-central1"
    name_prefix         = "s3"
    deployment_topology = "cloud_run_internal"
    auth_mode           = "VERIFIED_HMAC_MAPPING"
    vpc_network_id      = "projects/demo-migration-proj/global/networks/vpc-main"
    workload_sa_email   = "app@demo-migration-proj.iam.gserviceaccount.com"

    buckets = [
      {
        name = "artifacts"
      }
    ]
  }

  assert {
    condition     = output.internal_service_uri != null && output.bridge_env_vars["S3_MPU_STAGING_PREFIX"] == "_bridge_staging/"
    error_message = "Expected internal_service_uri and S3_MPU_STAGING_PREFIX."
  }

  assert {
    condition     = google_storage_bucket_iam_member.workload_object_user["artifacts"].role == "roles/storage.objectAdmin" && google_storage_bucket_iam_member.workload_bucket_reader["artifacts"].role == "roles/storage.bucketViewer"
    error_message = "Expected resource-level roles/storage.objectAdmin and roles/storage.bucketViewer."
  }
}

run "ubla_disabled_override" {
  command = plan

  variables {
    project_id   = "demo-migration-proj"
    region       = "us-central1"
    ubla_enabled = false
    buckets = [
      {
        name = "legacy-acl"
      }
    ]
  }

  assert {
    condition     = output.bridge_env_vars["S3_UBLA_ENABLED"] == "false" && google_storage_bucket.s3_bucket["legacy-acl"].uniform_bucket_level_access == false
    error_message = "Expected S3_UBLA_ENABLED=false and uniform_bucket_level_access=false when ubla_enabled is false."
  }
}

run "opt_in_locked_bucket_retention_isolated_from_staging" {
  command = plan

  variables {
    project_id                    = "demo-migration-proj"
    region                        = "us-central1"
    enable_staging_lifecycle_rule = false
    buckets = [
      {
        name                         = "compliance-vault"
        object_lock_enabled          = true
        lock_bucket_retention_policy = true
        default_retention_days       = 30
        default_retention_mode       = "COMPLIANCE"
      }
    ]
  }

  assert {
    condition     = google_storage_bucket.s3_bucket["compliance-vault"].enable_object_retention == true && one(google_storage_bucket.s3_bucket["compliance-vault"].retention_policy).is_locked == true && tonumber(one(google_storage_bucket.s3_bucket["compliance-vault"].retention_policy).retention_period) == 2592000 && length(google_storage_bucket.s3_bucket["compliance-vault"].lifecycle_rule) == 0
    error_message = "Expected opt-in locked bucket retention policy with no _bridge_staging/ lifecycle rule."
  }
}

run "reject_locked_bucket_retention_with_staging_lifecycle" {
  command = plan

  variables {
    project_id                    = "demo-migration-proj"
    region                        = "us-central1"
    enable_staging_lifecycle_rule = true
    buckets = [
      {
        name                         = "bad-worm-bucket"
        object_lock_enabled          = true
        lock_bucket_retention_policy = true
        default_retention_days       = 30
        default_retention_mode       = "COMPLIANCE"
      }
    ]
  }

  expect_failures = [
    var.buckets,
  ]
}

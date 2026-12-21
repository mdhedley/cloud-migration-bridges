mock_provider "google" {}

variables {
  project_id        = "test-proj-01"
  region            = "us-central1"
  name_prefix       = "orders"
  backend_profile   = "firestore-native"
  workload_sa_email = "bridge-sa@test-proj-01.iam.gserviceaccount.com"
}

# =============================================================================
# Cross-Variable Topology & Security Invariant Rejections
# =============================================================================

run "reject_cloud_run_internal_with_workload_passthrough" {
  command = plan

  variables {
    deployment_topology = "cloud_run_internal"
    auth_mode           = "WORKLOAD_PASSTHROUGH"
    vpc_network_id      = "projects/test-proj-01/global/networks/prod-vpc"
  }

  expect_failures = [var.auth_mode]
}

run "reject_cloud_run_internal_missing_vpc" {
  command = plan

  variables {
    deployment_topology = "cloud_run_internal"
    auth_mode           = "FEDERATED_PRINCIPAL"
    vpc_network_id      = null
  }

  expect_failures = [var.vpc_network_id]
}

run "reject_cloud_run_internal_blank_vpc" {
  command = plan

  variables {
    deployment_topology = "cloud_run_internal"
    auth_mode           = "FEDERATED_PRINCIPAL"
    vpc_network_id      = "   "
  }

  expect_failures = [var.vpc_network_id]
}

run "reject_cloud_run_internal_missing_workload_sa" {
  command = plan

  variables {
    deployment_topology = "cloud_run_internal"
    auth_mode           = "FEDERATED_PRINCIPAL"
    vpc_network_id      = "projects/test-proj-01/global/networks/prod-vpc"
    workload_sa_email   = null
  }

  expect_failures = [var.workload_sa_email]
}

# =============================================================================
# Grouped Independent Variable Validation Checks (Zero Weakened Assertions)
# =============================================================================

run "reject_invalid_enums_and_scalar_formats" {
  command = plan

  variables {
    deployment_topology       = "public_internet"
    audit_profile             = "debug_all"
    schema_mode               = "LEGACY_BLOB"
    backend_profile           = "FIRESTORE_ENTERPRISE"
    listen_port               = 80
    vpc_egress                = "PUBLIC_INTERNET"
    auto_provision_dev        = false
    allow_destructive_dev     = true
    enable_pubsub_seek_role   = true
    pubsub_seek_role_id       = "invalid-hyphen-role"
    audit_log_bucket_location = "global\"||true||\"x"
  }

  expect_failures = [
    var.deployment_topology,
    var.audit_profile,
    var.schema_mode,
    var.backend_profile,
    var.listen_port,
    var.vpc_egress,
    var.allow_destructive_dev,
    var.pubsub_seek_role_id,
    var.audit_log_bucket_location,
  ]
}

run "reject_trailing_hyphens_and_identity_injections_batch_1" {
  command = plan

  variables {
    project_id                     = "test-proj-"
    name_prefix                    = "prod-"
    bridge_slug                    = "aws-dynamodb-"
    audit_profile                  = "compliance_strict"
    immutable_audit_retention_days = 0
    labels = {
      Env = "prod"
    }
    oidc_jwks_uri              = "http://insecure.example.com/jwks"
    oidc_issuer                = "http://insecure.example.com"
    workload_sa_email          = "not-a-valid-email"
    bridge_image_tag           = "   "
    bridge_image_registry      = "ghcr.io/mdhedley/cloud-migration-bridges/"
    workforce_identity_pool_id = "//iam.googleapis.com/"
    workload_identity_pool_id  = "projects/123456789/locations/global/workloadIdentityPools/eks-prod\nINJECTED=1"
    sts_session_kms_key_id     = "projects/test-proj-01/locations/us-central1/keyRings/kr/cryptoKeys/k\"evil"
  }

  expect_failures = [
    var.project_id,
    var.name_prefix,
    var.bridge_slug,
    var.immutable_audit_retention_days,
    var.labels,
    var.oidc_jwks_uri,
    var.oidc_issuer,
    var.workload_sa_email,
    var.bridge_image_tag,
    var.bridge_image_registry,
    var.workforce_identity_pool_id,
    var.workload_identity_pool_id,
    var.sts_session_kms_key_id,
  ]
}

run "reject_collection_null_elements_and_values" {
  command = plan

  variables {
    app_env_var_keys = [null]
    app_endpoint_env_vars = {
      AWS_ENDPOINT_URL_S3 = null
    }
    oidc_audiences               = [null]
    audit_config_services        = [null]
    enable_pubsub_seek_role      = true
    pubsub_seek_subscription_ids = [null]
    extra_env_vars = {
      CUSTOM_FLAG = null
    }
    extra_app_env_vars = {
      APP_FLAG = null
    }
    gcp_resource_ids = {
      spanner_db = null
    }
  }

  expect_failures = [
    var.app_env_var_keys,
    var.app_endpoint_env_vars,
    var.oidc_audiences,
    var.audit_config_services,
    var.pubsub_seek_subscription_ids,
    var.extra_env_vars,
    var.extra_app_env_vars,
    var.gcp_resource_ids,
  ]
}

run "reject_collection_invalid_formats_batch_1" {
  command = plan

  variables {
    app_env_var_keys = ["", "   "]
    app_endpoint_env_vars = {
      "BAD KEY" = "__BRIDGE_ENDPOINT__"
    }
    oidc_audiences               = ["", "   "]
    audit_config_services        = [""]
    enable_pubsub_seek_role      = true
    pubsub_seek_subscription_ids = [""]
    extra_env_vars = {
      "BAD KEY" = "val"
    }
    extra_app_env_vars = {
      "123_INVALID" = "val"
    }
    gcp_resource_ids = {
      "   " = "projects/test-proj-01/topics/orders"
    }
  }

  expect_failures = [
    var.app_env_var_keys,
    var.app_endpoint_env_vars,
    var.oidc_audiences,
    var.audit_config_services,
    var.pubsub_seek_subscription_ids,
    var.extra_env_vars,
    var.extra_app_env_vars,
    var.gcp_resource_ids,
  ]
}

run "reject_security_and_format_edge_cases_batch_2" {
  command = plan

  variables {
    immutable_audit_retention_days = -30
    labels = {
      env = "prod us"
    }
    oidc_jwks_uri                = "https://   "
    oidc_issuer                  = "https://   "
    workload_sa_email            = "a\"||true||\"@b.c"
    bridge_image_tag             = "latest"
    bridge_image_registry        = "ghcr.io/mdhedley/repo\nevil"
    workforce_identity_pool_id   = "locations/global/workforcePools/entra-prod/"
    oidc_audiences               = ["legit-aud,evil-aud"]
    audit_config_services        = ["not a valid service!"]
    enable_pubsub_seek_role      = true
    pubsub_seek_subscription_ids = ["bad sub"]
  }

  expect_failures = [
    var.immutable_audit_retention_days,
    var.labels,
    var.oidc_jwks_uri,
    var.oidc_issuer,
    var.workload_sa_email,
    var.bridge_image_tag,
    var.bridge_image_registry,
    var.workforce_identity_pool_id,
    var.oidc_audiences,
    var.audit_config_services,
    var.pubsub_seek_subscription_ids,
  ]
}

run "reject_security_and_format_edge_cases_batch_3" {
  command = plan

  variables {
    immutable_audit_retention_days = 3651
    oidc_jwks_uri                  = "https://valid.example.com/jwks\nINJECTED=1"
    oidc_issuer                    = "https://valid.example.com\nINJECTED=1"
    workload_sa_email              = "a\\evil@b.c"
    bridge_image_tag               = ":latest"
    workforce_identity_pool_id     = "/locations/global/workforcePools/entra-prod"
    enable_pubsub_seek_role        = true
    pubsub_seek_subscription_ids   = ["orders-sub-a", "orders-sub-a"]
  }

  expect_failures = [
    var.immutable_audit_retention_days,
    var.oidc_jwks_uri,
    var.oidc_issuer,
    var.workload_sa_email,
    var.bridge_image_tag,
    var.workforce_identity_pool_id,
    var.pubsub_seek_subscription_ids,
  ]
}

run "reject_security_and_format_edge_cases_batch_4" {
  command = plan

  variables {
    auth_mode                      = "ANONYMOUS"
    immutable_audit_retention_days = 30.5
    bridge_image_tag               = ":v1.0.0"
    workforce_identity_pool_id     = "  locations/global/workforcePools/entra-prod\nINJECTED=1  "
  }

  expect_failures = [
    var.auth_mode,
    var.immutable_audit_retention_days,
    var.bridge_image_tag,
    var.workforce_identity_pool_id,
  ]
}

run "reject_bridge_image_tag_uppercase_sha256" {
  command = plan

  variables {
    bridge_image_tag = "@SHA256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
  }

  expect_failures = [var.bridge_image_tag]
}

run "reject_bridge_image_tag_spaces" {
  command = plan

  variables {
    bridge_image_tag = "v1.0.0 evil"
  }

  expect_failures = [var.bridge_image_tag]
}

run "reject_bridge_image_tag_truncated_digest" {
  command = plan

  variables {
    bridge_image_tag = "@sha256:abc"
  }

  expect_failures = [var.bridge_image_tag]
}

run "reject_bridge_image_tag_latest_with_digest" {
  command = plan

  variables {
    bridge_image_tag = "latest@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
  }

  expect_failures = [var.bridge_image_tag]
}

# =============================================================================
# 3-State IAM Toggle Lifecycle Precondition Rejections (U1, U2, U3)
# =============================================================================

run "reject_explicit_iam_toggles_true_with_null_workload_sa" {
  command = plan

  variables {
    workload_sa_email                   = null
    sts_session_kms_key_id              = "projects/test-proj-01/locations/us-central1/keyRings/bridge-kr/cryptoKeys/sts-aead"
    enable_audit_log_writer_iam         = true
    enable_kms_sts_iam                  = true
    enable_pubsub_seek_role             = true
    enable_pubsub_seek_subscription_iam = true
    pubsub_seek_subscription_ids        = ["orders-sub-a"]
  }

  expect_failures = [
    google_project_iam_member.audit_log_writer,
    google_kms_crypto_key_iam_member.sts_session_aead,
    google_pubsub_subscription_iam_member.pubsub_seek,
  ]
}

run "reject_enable_kms_sts_iam_true_with_null_kms_key" {
  command = plan

  variables {
    workload_sa_email      = "bridge-sa@test-proj-01.iam.gserviceaccount.com"
    sts_session_kms_key_id = null
    enable_kms_sts_iam     = true
  }

  expect_failures = [google_kms_crypto_key_iam_member.sts_session_aead]
}

run "reject_invalid_shutdown_and_probe_lifecycle_inputs" {
  command = plan

  variables {
    shutdown_drain_delay                 = "-5s"
    shutdown_timeout                     = "invalid"
    startup_probe_period_seconds         = 0
    k8s_termination_grace_period_seconds = 0
  }

  expect_failures = [
    var.shutdown_drain_delay,
    var.shutdown_timeout,
    var.startup_probe_period_seconds,
    var.k8s_termination_grace_period_seconds,
  ]
}

run "reject_zero_shutdown_timeout_seconds" {
  command = plan

  variables {
    shutdown_timeout = "0s"
  }

  expect_failures = [var.shutdown_timeout]
}

run "reject_zero_shutdown_timeout_millis" {
  command = plan

  variables {
    shutdown_timeout = "0ms"
  }

  expect_failures = [var.shutdown_timeout]
}

run "reject_zero_shutdown_timeout_minutes" {
  command = plan

  variables {
    shutdown_timeout = "0m"
  }

  expect_failures = [var.shutdown_timeout]
}

mock_provider "google" {}

run "sidecar_spec_secrets_kms_and_unified_endpoints" {
  command = plan

  variables {
    project_id          = "demo-migration-proj"
    region              = "us-central1"
    name_prefix         = "sec"
    deployment_topology = "sidecar_spec"
    auth_mode           = "FEDERATED_PRINCIPAL"
    audit_profile       = "mutations_and_denials"
    cache_ttl_seconds   = 45

    secrets = [
      {
        name                  = "prod/db/password"
        replication_locations = ["us-central1", "us-east1"]
      }
    ]

    ssm_parameters = [
      {
        name = "/app/db/host"
      }
    ]

    kms_keys = [
      {
        name    = "app-master-key"
        purpose = "ENCRYPT_DECRYPT"
      },
      {
        name      = "jwt-signing-key"
        purpose   = "ASYMMETRIC_SIGN"
        algorithm = "EC_SIGN_P256_SHA256"
      }
    ]
  }

  assert {
    condition     = output.cloud_run_sidecar_container.ports.container_port == 8091
    error_message = "Expected sidecar container port 8091."
  }

  assert {
    condition     = output.app_env_vars["AWS_ENDPOINT_URL_SECRETS_MANAGER"] == "http://127.0.0.1:8091" && output.app_env_vars["AWS_ENDPOINT_URL_SSM"] == "http://127.0.0.1:8091" && output.app_env_vars["AWS_ENDPOINT_URL_KMS"] == "http://127.0.0.1:8091" && output.app_env_vars["AWS_ENDPOINT_URL_STS"] == "http://127.0.0.1:8091" && output.app_env_vars["AZURE_KEYVAULT_URL"] == "http://127.0.0.1:8091" && output.app_env_vars["AZURE_APPCONFIG_ENDPOINT"] == "http://127.0.0.1:8091"
    error_message = "Expected all 6 unified AWS/Azure secrets, config, and KMS loopback endpoints."
  }

  assert {
    condition     = google_secret_manager_secret.managed_secret["secret:prod/db/password"].secret_id == "prod_--_db_--_password" && google_secret_manager_secret.managed_secret["ssm:/app/db/host"].secret_id == "ssm_--_app_--_db_--_host"
    error_message = "Expected hierarchical secret IDs mapped with _--_."
  }

  assert {
    condition     = google_kms_crypto_key.bridge_key["app-master-key"].purpose == "ENCRYPT_DECRYPT" && google_kms_crypto_key.bridge_key["jwt-signing-key"].rotation_period == null
    error_message = "Expected symmetric encryption key and asymmetric signing key without rotation_period."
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

run "cloud_run_internal_with_resource_level_secret_and_kms_iam" {
  command = plan

  variables {
    project_id          = "demo-migration-proj"
    region              = "us-central1"
    name_prefix         = "kms"
    deployment_topology = "cloud_run_internal"
    auth_mode           = "VERIFIED_HMAC_MAPPING"
    vpc_network_id      = "projects/demo-migration-proj/global/networks/vpc-main"
    workload_sa_email   = "app@demo-migration-proj.iam.gserviceaccount.com"

    secrets = [
      {
        name = "api-token"
      }
    ]

    kms_keys = [
      {
        name    = "envelope-key"
        purpose = "ENCRYPT_DECRYPT"
      },
      {
        name      = "code-signer"
        purpose   = "ASYMMETRIC_SIGN"
        algorithm = "RSA_SIGN_PSS_2048_SHA256"
      }
    ]
  }

  assert {
    condition     = output.internal_service_uri != null && output.bridge_env_vars["SECRET_CACHE_TTL_SECONDS"] == "60"
    error_message = "Expected internal_service_uri and SECRET_CACHE_TTL_SECONDS."
  }

  assert {
    condition     = google_secret_manager_secret_iam_member.workload_secret_accessor["secret:api-token"].role == "roles/secretmanager.secretAccessor" && google_secret_manager_secret_iam_member.workload_secret_version_manager["secret:api-token"].role == "roles/secretmanager.secretVersionManager"
    error_message = "Expected resource-level Secret Manager accessor and versionManager bindings."
  }

  assert {
    condition     = google_kms_crypto_key_iam_member.workload_kms_crypto["envelope-key"].role == "roles/cloudkms.cryptoKeyEncrypterDecrypter" && google_kms_crypto_key_iam_member.workload_kms_crypto["code-signer"].role == "roles/cloudkms.signerVerifier"
    error_message = "Expected resource-level KMS encrypterDecrypter and signerVerifier bindings."
  }
}

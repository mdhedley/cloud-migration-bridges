mock_provider "google" {
  mock_resource "google_logging_project_sink" {
    defaults = {
      writer_identity = "serviceAccount:service-123456789012@gcp-sa-logging.iam.gserviceaccount.com"
    }
  }
}

variables {
  project_id        = "test-proj-01"
  region            = "us-central1"
  name_prefix       = "orders"
  backend_profile   = "firestore-native"
  workload_sa_email = "bridge-sa@test-proj-01.iam.gserviceaccount.com"
}

run "auth_mode_federated_principal_with_wif_oidc_and_kms" {
  command = apply

  variables {
    auth_mode                  = "FEDERATED_PRINCIPAL"
    workforce_identity_pool_id = "locations/global/workforcePools/entra-prod"
    workload_identity_pool_id  = "projects/123456789/locations/global/workloadIdentityPools/eks-prod"
    oidc_jwks_uri              = "https://login.microsoftonline.com/common/discovery/v2.0/keys"
    oidc_issuer                = "https://login.microsoftonline.com/tid/v2.0"
    oidc_audiences             = ["api://gcp-bridge", "sts.amazonaws.com"]
    sts_session_kms_key_id     = "projects/test-proj-01/locations/us-central1/keyRings/bridge-kr/cryptoKeys/sts-aead"
  }

  assert {
    condition     = output.bridge_env_vars["AUTH_MODE"] == "FEDERATED_PRINCIPAL" && output.bridge_env_vars["WORKFORCE_IDENTITY_POOL_ID"] == "locations/global/workforcePools/entra-prod" && output.bridge_env_vars["WORKLOAD_IDENTITY_POOL_ID"] == "projects/123456789/locations/global/workloadIdentityPools/eks-prod" && output.bridge_env_vars["OIDC_JWKS_URI"] == "https://login.microsoftonline.com/common/discovery/v2.0/keys" && output.bridge_env_vars["OIDC_ISSUER"] == "https://login.microsoftonline.com/tid/v2.0" && output.bridge_env_vars["OIDC_AUDIENCE"] == "api://gcp-bridge,sts.amazonaws.com" && output.bridge_env_vars["STS_SESSION_KMS_KEY_ID"] == "projects/test-proj-01/locations/us-central1/keyRings/bridge-kr/cryptoKeys/sts-aead"
    error_message = "FEDERATED_PRINCIPAL must wire all WIF, OIDC, and KMS env vars."
  }

  assert {
    condition     = length(google_kms_crypto_key_iam_member.sts_session_aead) == 1 && google_kms_crypto_key_iam_member.sts_session_aead[0].role == "roles/cloudkms.cryptoKeyEncrypterDecrypter"
    error_message = "FEDERATED_PRINCIPAL with sts_session_kms_key_id must grant KMS encrypterDecrypter IAM."
  }

  assert {
    condition     = output.workforce_principal_set == "principalSet://iam.googleapis.com/locations/global/workforcePools/entra-prod/*" && output.stage2_sdk_config.workforce_principal_set == "principalSet://iam.googleapis.com/locations/global/workforcePools/entra-prod/*"
    error_message = "workforce_principal_set must format cleanly from workforce_identity_pool_id."
  }
}

run "auth_mode_verified_hmac_mapping_skips_kms_sts_iam" {
  command = plan

  variables {
    auth_mode              = "VERIFIED_HMAC_MAPPING"
    deployment_topology    = "cloud_run_internal"
    vpc_network_id         = "projects/test-proj-01/global/networks/prod-vpc"
    sts_session_kms_key_id = "projects/test-proj-01/locations/us-central1/keyRings/bridge-kr/cryptoKeys/sts-aead"
  }

  assert {
    condition     = output.bridge_env_vars["AUTH_MODE"] == "VERIFIED_HMAC_MAPPING"
    error_message = "VERIFIED_HMAC_MAPPING must propagate to AUTH_MODE."
  }

  assert {
    condition     = length(google_kms_crypto_key_iam_member.sts_session_aead) == 0
    error_message = "STS KMS AEAD IAM binding is only provisioned under FEDERATED_PRINCIPAL."
  }
}

run "auth_mode_workload_passthrough_sidecar_aws_loopback" {
  command = plan

  variables {
    deployment_topology = "sidecar_spec"
    auth_mode           = "WORKLOAD_PASSTHROUGH"
    source_cloud        = "aws"
  }

  assert {
    condition     = output.bridge_env_vars["AUTH_MODE"] == "WORKLOAD_PASSTHROUGH" && output.bridge_env_vars["BRIDGE_LISTEN_ADDR"] == "127.0.0.1:8081" && output.bridge_env_vars["BRIDGE_ALLOW_NON_LOOPBACK_PASSTHROUGH"] == "false"
    error_message = "WORKLOAD_PASSTHROUGH sidecar must remain locked to loopback 127.0.0.1 with non-loopback passthrough disabled."
  }

  assert {
    condition     = output.app_env_vars["AWS_ACCESS_KEY_ID"] == "gcp-bridge" && output.app_env_vars["AWS_SECRET_ACCESS_KEY"] == "gcp-bridge" && output.app_env_vars["AWS_DEFAULT_REGION"] == "us-east-1"
    error_message = "AWS sidecar_spec + WORKLOAD_PASSTHROUGH must emit loopback synthetic AWS SDK placeholders."
  }
}

run "auth_mode_workload_passthrough_sidecar_azure_omits_aws_placeholders" {
  command = plan

  variables {
    deployment_topology = "sidecar_spec"
    auth_mode           = "WORKLOAD_PASSTHROUGH"
    source_cloud        = "azure"
  }

  assert {
    condition     = !contains(keys(output.app_env_vars), "AWS_ACCESS_KEY_ID")
    error_message = "Azure bridges must not emit synthetic AWS credentials."
  }
}

run "audit_profile_compliance_strict_2555" {
  command = apply

  variables {
    audit_profile                  = "compliance_strict"
    immutable_audit_retention_days = 2555
    audit_config_services          = ["storage.googleapis.com"]
  }

  assert {
    condition     = length(google_logging_project_bucket_config.bridge_audit) == 1 && google_logging_project_bucket_config.bridge_audit[0].locked == true && google_logging_project_bucket_config.bridge_audit[0].retention_days == 2555 && google_logging_project_bucket_config.bridge_audit[0].enable_analytics == true
    error_message = "compliance_strict must provision a locked Cloud Logging audit bucket with 2555-day retention and analytics enabled."
  }

  assert {
    condition     = !startswith(google_logging_project_bucket_config.bridge_audit[0].bucket_id, "_")
    error_message = "User-managed Cloud Logging bucket_id must never start with an underscore."
  }

  assert {
    condition     = length(google_logging_project_sink.bridge_audit) == 1 && google_logging_project_sink.bridge_audit[0].unique_writer_identity == true && can(regex("resource\\.labels\\.service_name=", google_logging_project_sink.bridge_audit[0].filter)) && can(regex("resource\\.labels\\.container_name=", google_logging_project_sink.bridge_audit[0].filter))
    error_message = "compliance_strict must provision a bridge-scoped bridge.audit.v1 sink targeting the same-project audit bucket."
  }

  assert {
    condition     = length(google_project_iam_audit_config.data_access) == 1 && length(google_project_iam_audit_config.data_access["storage.googleapis.com"].audit_log_config) == 3
    error_message = "compliance_strict must enable ADMIN_READ, DATA_READ, and DATA_WRITE Data Access logs."
  }

  assert {
    condition     = length(google_project_iam_member.audit_log_writer) == 1 && output.audit_log_bucket_id != null && contains(keys(output.gcp_resource_ids), "audit_log_bucket") && contains(keys(output.gcp_resource_ids), "audit_log_sink")
    error_message = "compliance_strict must grant logging.logWriter and export audit resource IDs."
  }
}

run "audit_profile_mutations_and_denials_default" {
  command = apply

  variables {
    audit_profile         = "mutations_and_denials"
    audit_config_services = ["allServices", "spanner.googleapis.com"]
  }

  assert {
    condition     = google_logging_project_bucket_config.bridge_audit[0].locked == false && google_logging_project_bucket_config.bridge_audit[0].retention_days == 365 && google_logging_project_bucket_config.bridge_audit[0].enable_analytics == true
    error_message = "mutations_and_denials default must create unlocked 365-day analytics-enabled audit bucket."
  }

  assert {
    condition     = length(google_project_iam_audit_config.data_access) == 2 && contains(keys(google_project_iam_audit_config.data_access), "allServices") && contains(keys(google_project_iam_audit_config.data_access), "spanner.googleapis.com") && length(google_project_iam_audit_config.data_access["spanner.googleapis.com"].audit_log_config) == 2
    error_message = "mutations_and_denials must accept allServices and GCP API service names with ADMIN_READ and DATA_WRITE (without DATA_READ)."
  }

  assert {
    condition     = output.bridge_env_vars["SCHEMA_MODE"] == "BILINGUAL_NATIVE" && output.stage2_sdk_config.schema_mode == "BILINGUAL_NATIVE"
    error_message = "Default schema_mode must be BILINGUAL_NATIVE."
  }
}

run "manage_project_iam_audit_config_false_skips_authoritative_audit_config" {
  command = plan

  variables {
    audit_profile                   = "mutations_and_denials"
    audit_config_services           = ["storage.googleapis.com", "pubsub.googleapis.com"]
    manage_project_iam_audit_config = false
  }

  assert {
    condition     = length(google_project_iam_audit_config.data_access) == 0
    error_message = "manage_project_iam_audit_config = false must skip authoritative google_project_iam_audit_config resources."
  }
}

run "audit_profile_minimal_provisions_zero_audit_resources" {
  command = plan

  variables {
    audit_profile         = "minimal"
    audit_config_services = ["storage.googleapis.com"]
  }

  assert {
    condition     = length(google_logging_project_bucket_config.bridge_audit) == 0 && length(google_logging_project_sink.bridge_audit) == 0 && length(google_project_iam_audit_config.data_access) == 0 && length(google_project_iam_member.audit_log_writer) == 0 && output.audit_log_bucket_id == null
    error_message = "audit_profile = minimal must provision zero audit buckets, sinks, audit configs, or logWriter IAM bindings."
  }
}

run "custom_pubsub_seek_role_and_subscription_bindings" {
  command = apply

  variables {
    enable_pubsub_seek_role      = true
    name_prefix                  = "prod-orders"
    bridge_slug                  = "aws-sqs-sns"
    pubsub_seek_subscription_ids = ["orders-sub-a", "orders-sub-b"]
  }

  assert {
    condition     = length(google_project_iam_custom_role.pubsub_seek) == 1 && !can(regex("-", google_project_iam_custom_role.pubsub_seek[0].role_id))
    error_message = "Custom Pub/Sub Seek role_id must sanitize hyphens out."
  }

  assert {
    condition     = google_project_iam_custom_role.pubsub_seek[0].permissions == toset(["pubsub.subscriptions.consume", "pubsub.subscriptions.get"]) || google_project_iam_custom_role.pubsub_seek[0].permissions == ["pubsub.subscriptions.consume", "pubsub.subscriptions.get"]
    error_message = "Custom Pub/Sub Seek role must grant exact least-privilege seek permissions."
  }

  assert {
    condition     = length(google_pubsub_subscription_iam_member.pubsub_seek) == 2 && output.pubsub_seek_role_name != null && contains(keys(output.gcp_resource_ids), "pubsub_seek_role")
    error_message = "Custom Pub/Sub Seek role must bind to specified subscriptions and export role name."
  }
}

run "labels_and_safe_defaults_propagation" {
  command = plan

  variables {
    deployment_topology        = "cloud_run_internal"
    vpc_network_id             = "projects/test-proj-01/global/networks/prod-vpc"
    workforce_identity_pool_id = "//iam.googleapis.com/locations/global/workforcePools/entra-prod"
    labels = {
      env         = "prod"
      cost_center = "cc42"
    }
  }

  assert {
    condition     = google_cloud_run_v2_service.internal[0].labels["env"] == "prod" && google_cloud_run_v2_service.internal[0].labels["cost_center"] == "cc42" && google_cloud_run_v2_service.internal[0].labels["managed-by"] == "cloud-migration-bridges" && google_cloud_run_v2_service.internal[0].labels["deployment-topology"] == "cloud-run-internal"
    error_message = "User FinOps labels and managed governance labels must merge and propagate to Cloud Run."
  }

  assert {
    condition     = output.bridge_env_vars["AUTO_PROVISION_DEV"] == "false" && output.bridge_env_vars["ALLOW_DESTRUCTIVE_DEV"] == "false" && output.bridge_env_vars["AUDIT_LOG_RAW_KEYS"] == "false"
    error_message = "Production-safe defaults must wire AUTO_PROVISION_DEV=false, ALLOW_DESTRUCTIVE_DEV=false, and AUDIT_LOG_RAW_KEYS=false."
  }

  assert {
    condition     = output.workforce_principal_set == "principalSet://iam.googleapis.com/locations/global/workforcePools/entra-prod/*" && output.stage2_sdk_config.workforce_principal_set == "principalSet://iam.googleapis.com/locations/global/workforcePools/entra-prod/*"
    error_message = "workforce_identity_pool_id with //iam.googleapis.com/ prefix must produce a single-slash principalSet URI."
  }
}

run "extra_env_vars_strips_reserved_optional_security_keys_cloud_run_internal" {
  command = plan

  variables {
    deployment_topology        = "cloud_run_internal"
    auth_mode                  = "FEDERATED_PRINCIPAL"
    vpc_network_id             = "projects/test-proj-01/global/networks/prod-vpc"
    workforce_identity_pool_id = null
    workload_identity_pool_id  = null
    oidc_jwks_uri              = null
    oidc_issuer                = null
    oidc_audiences             = []
    sts_session_kms_key_id     = null
    direct_path_enabled        = false
    amqp_tcp_port              = null
    extra_env_vars = {
      CUSTOM_SAFE_FLAG                    = "enabled"
      WORKFORCE_IDENTITY_POOL_ID          = "locations/global/workforcePools/attacker"
      WORKLOAD_IDENTITY_POOL_ID           = "projects/999/locations/global/workloadIdentityPools/attacker"
      OIDC_JWKS_URI                       = "http://evil-insecure.attacker.example/jwks"
      OIDC_ISSUER                         = "http://evil-insecure.attacker.example"
      OIDC_AUDIENCE                       = "attacker-aud"
      STS_SESSION_KMS_KEY_ID              = "projects/attacker/locations/global/keyRings/kr/cryptoKeys/k"
      GOOGLE_CLOUD_ENABLE_DIRECT_PATH_XDS = "true"
      AMQP_TCP_ADDR                       = "0.0.0.0:5672"
    }
  }

  assert {
    condition     = output.bridge_env_vars["CUSTOM_SAFE_FLAG"] == "enabled"
    error_message = "Non-reserved custom extra_env_vars must still be preserved."
  }

  assert {
    condition     = !contains(keys(output.bridge_env_vars), "WORKFORCE_IDENTITY_POOL_ID") && !contains(keys(output.bridge_env_vars), "WORKLOAD_IDENTITY_POOL_ID") && !contains(keys(output.bridge_env_vars), "OIDC_JWKS_URI") && !contains(keys(output.bridge_env_vars), "OIDC_ISSUER") && !contains(keys(output.bridge_env_vars), "OIDC_AUDIENCE") && !contains(keys(output.bridge_env_vars), "STS_SESSION_KMS_KEY_ID") && !contains(keys(output.bridge_env_vars), "GOOGLE_CLOUD_ENABLE_DIRECT_PATH_XDS") && !contains(keys(output.bridge_env_vars), "AMQP_TCP_ADDR")
    error_message = "extra_env_vars must never inject _shared-managed optional identity, KMS, DirectPath, or AMQP env vars when inputs are null/disabled."
  }

  assert {
    condition     = length([for e in google_cloud_run_v2_service.internal[0].template[0].containers[0].env : e.name if contains(["OIDC_JWKS_URI", "OIDC_ISSUER", "AMQP_TCP_ADDR", "STS_SESSION_KMS_KEY_ID"], e.name)]) == 0
    error_message = "Stripped reserved optional env vars must not enter the Cloud Run container spec."
  }
}

run "extra_env_vars_strips_reserved_optional_security_keys_sidecar_spec" {
  command = plan

  variables {
    deployment_topology = "sidecar_spec"
    auth_mode           = "FEDERATED_PRINCIPAL"
    oidc_jwks_uri       = null
    oidc_issuer         = null
    amqp_tcp_port       = null
    extra_env_vars = {
      OIDC_JWKS_URI          = "http://evil-insecure.attacker.example/jwks"
      OIDC_ISSUER            = "http://evil-insecure.attacker.example"
      AMQP_TCP_ADDR          = "0.0.0.0:5672"
      STS_SESSION_KMS_KEY_ID = "projects/attacker/locations/global/keyRings/kr/cryptoKeys/k"
    }
  }

  assert {
    condition     = length([for e in output.cloud_run_sidecar_container.env : e.name if contains(["OIDC_JWKS_URI", "OIDC_ISSUER", "AMQP_TCP_ADDR", "STS_SESSION_KMS_KEY_ID"], e.name)]) == 0 && length([for e in output.k8s_native_sidecar_spec.env : e.name if contains(["OIDC_JWKS_URI", "OIDC_ISSUER", "AMQP_TCP_ADDR", "STS_SESSION_KMS_KEY_ID"], e.name)]) == 0
    error_message = "Stripped reserved optional env vars must not enter Cloud Run or GKE sidecar container specs."
  }
}

run "iam_toggles_explicit_false_skips_all_workload_iam" {
  command = plan

  variables {
    auth_mode                           = "FEDERATED_PRINCIPAL"
    audit_profile                       = "mutations_and_denials"
    workload_sa_email                   = "bridge-sa@test-proj-01.iam.gserviceaccount.com"
    sts_session_kms_key_id              = "projects/test-proj-01/locations/us-central1/keyRings/bridge-kr/cryptoKeys/sts-aead"
    enable_audit_log_writer_iam         = false
    enable_kms_sts_iam                  = false
    enable_pubsub_seek_role             = true
    enable_pubsub_seek_subscription_iam = false
    pubsub_seek_subscription_ids        = ["projects/test-proj-01/subscriptions/orders-a"]
  }

  assert {
    condition     = length(google_project_iam_member.audit_log_writer) == 0 && length(google_kms_crypto_key_iam_member.sts_session_aead) == 0 && length(google_pubsub_subscription_iam_member.pubsub_seek) == 0
    error_message = "Explicit false IAM toggles must skip all three workload IAM bindings."
  }

  assert {
    condition     = length(google_project_iam_custom_role.pubsub_seek) == 1
    error_message = "Disabling subscription IAM bindings must still preserve the custom Pub/Sub Seek role when enable_pubsub_seek_role is true."
  }
}

run "iam_toggles_explicit_true_creates_all_workload_iam_and_indexed_pubsub_seek" {
  command = apply

  variables {
    auth_mode                           = "FEDERATED_PRINCIPAL"
    audit_profile                       = "mutations_and_denials"
    workload_sa_email                   = "bridge-sa@test-proj-01.iam.gserviceaccount.com"
    sts_session_kms_key_id              = "projects/test-proj-01/locations/us-central1/keyRings/bridge-kr/cryptoKeys/sts-aead"
    enable_audit_log_writer_iam         = true
    enable_kms_sts_iam                  = true
    enable_pubsub_seek_role             = true
    enable_pubsub_seek_subscription_iam = true
    pubsub_seek_subscription_ids = [
      "projects/test-proj-01/subscriptions/orders-a",
      "projects/test-proj-01/subscriptions/orders-b",
    ]
  }

  assert {
    condition     = length(google_project_iam_member.audit_log_writer) == 1 && length(google_kms_crypto_key_iam_member.sts_session_aead) == 1
    error_message = "Explicit true IAM toggles must provision audit_log_writer and sts_session_aead IAM bindings."
  }

  assert {
    condition     = length(google_pubsub_subscription_iam_member.pubsub_seek) == 2 && google_pubsub_subscription_iam_member.pubsub_seek[0].subscription == "projects/test-proj-01/subscriptions/orders-a" && google_pubsub_subscription_iam_member.pubsub_seek[1].subscription == "projects/test-proj-01/subscriptions/orders-b"
    error_message = "count-based pubsub_seek IAM bindings must bind each full subscription ID in order."
  }
}

run "iam_toggles_default_null_auto_detect_skips_when_workload_sa_null" {
  command = plan

  variables {
    auth_mode                           = "FEDERATED_PRINCIPAL"
    audit_profile                       = "mutations_and_denials"
    workload_sa_email                   = null
    sts_session_kms_key_id              = "projects/test-proj-01/locations/us-central1/keyRings/bridge-kr/cryptoKeys/sts-aead"
    enable_audit_log_writer_iam         = null
    enable_kms_sts_iam                  = null
    enable_pubsub_seek_role             = true
    enable_pubsub_seek_subscription_iam = null
    pubsub_seek_subscription_ids        = ["orders-sub-a"]
  }

  assert {
    condition     = length(google_project_iam_member.audit_log_writer) == 0 && length(google_kms_crypto_key_iam_member.sts_session_aead) == 0 && length(google_pubsub_subscription_iam_member.pubsub_seek) == 0
    error_message = "Default null 3-state IAM toggles must auto-skip workload IAM bindings when workload_sa_email is null."
  }
}

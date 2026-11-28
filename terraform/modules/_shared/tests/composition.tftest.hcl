mock_provider "google" {
  mock_resource "google_logging_project_sink" {
    defaults = {
      writer_identity = "serviceAccount:service-123456789012@gcp-sa-logging.iam.gserviceaccount.com"
    }
  }
}

run "compose_aws_sqs_sns_sidecar_with_seek_role" {
  command = apply

  variables {
    project_id                   = "test-proj-01"
    region                       = "us-central1"
    name_prefix                  = "checkout"
    bridge_slug                  = "aws-sqs-sns"
    source_cloud                 = "aws"
    backend_profile              = "cloud-pubsub"
    workload_sa_email            = "checkout-sa@test-proj-01.iam.gserviceaccount.com"
    enable_pubsub_seek_role      = true
    pubsub_seek_subscription_ids = ["checkout-orders-sub"]
    app_env_var_keys             = ["AWS_ENDPOINT_URL_SQS", "AWS_ENDPOINT_URL_SNS", "AWS_ENDPOINT_URL_STS"]
    gcp_resource_ids = {
      orders_topic = "projects/test-proj-01/topics/checkout-orders"
    }
    extra_env_vars = {
      PUBSUB_TOPIC_MAP_JSON = "{\"orders\":\"projects/test-proj-01/topics/checkout-orders\"}"
    }
  }

  assert {
    condition     = output.cloud_run_sidecar_container.ports.container_port == 8083 && output.cloud_run_sidecar_container.resources.cpu_idle == false
    error_message = "aws-sqs-sns composition must use D-5 port 8083 and cpu_idle = false."
  }

  assert {
    condition     = output.app_env_vars["AWS_ENDPOINT_URL_SQS"] == "http://127.0.0.1:8083" && output.app_env_vars["AWS_ENDPOINT_URL_SNS"] == "http://127.0.0.1:8083" && output.app_env_vars["AWS_ENDPOINT_URL_STS"] == "http://127.0.0.1:8083"
    error_message = "All three AWS SQS/SNS/STS endpoint env vars must point to 127.0.0.1:8083."
  }

  assert {
    condition     = output.gcp_resource_ids["orders_topic"] == "projects/test-proj-01/topics/checkout-orders" && contains(keys(output.gcp_resource_ids), "pubsub_seek_role")
    error_message = "gcp_resource_ids must merge caller topic IDs with _shared custom Pub/Sub Seek role."
  }
}

run "compose_secrets_kms_compliance_strict" {
  command = apply

  variables {
    project_id                     = "test-proj-01"
    region                         = "us-central1"
    name_prefix                    = "vault"
    bridge_slug                    = "secrets-config-kms"
    source_cloud                   = "multi-cloud"
    backend_profile                = "secretmanager-parammanager-kms-cloudrun"
    audit_profile                  = "compliance_strict"
    immutable_audit_retention_days = 2555
    schema_mode                    = "STRICT_ENVELOPE"
    sts_session_kms_key_id         = "projects/test-proj-01/locations/us-central1/keyRings/vault/cryptoKeys/sts"
    workload_sa_email              = "vault-sa@test-proj-01.iam.gserviceaccount.com"
    audit_config_services          = ["secretmanager.googleapis.com", "cloudkms.googleapis.com"]
  }

  assert {
    condition     = output.cloud_run_sidecar_container.ports.container_port == 8091
    error_message = "secrets-config-kms must resolve D-5 port 8091."
  }

  assert {
    condition     = google_logging_project_bucket_config.bridge_audit[0].locked == true && google_logging_project_bucket_config.bridge_audit[0].retention_days == 2555
    error_message = "secrets-config-kms compliance_strict must lock audit bucket for 2555 days."
  }

  assert {
    condition     = length(google_project_iam_audit_config.data_access) == 2 && length(google_kms_crypto_key_iam_member.sts_session_aead) == 1
    error_message = "secrets-config-kms must configure Data Access logs for both services and bind KMS AEAD IAM."
  }

  assert {
    condition     = output.bridge_env_vars["SCHEMA_MODE"] == "STRICT_ENVELOPE" && output.stage2_sdk_config.schema_mode == "STRICT_ENVELOPE"
    error_message = "STRICT_ENVELOPE must propagate to bridge_env_vars and stage2_sdk_config."
  }
}

run "compose_azure_eventhubs_amqp_and_directpath" {
  command = plan

  variables {
    project_id          = "test-proj-01"
    region              = "europe-west4"
    name_prefix         = "telemetry"
    bridge_slug         = "azure-eventhubs"
    source_cloud        = "azure"
    backend_profile     = "eventarc-pubsub"
    amqp_tcp_port       = 5673
    direct_path_enabled = true
    enable_http2        = true
    extra_app_env_vars = {
      EVENTHUB_CONNECTION_STRING = "Endpoint=sb://127.0.0.1:5673/;SharedAccessKeyName=bridge;SharedAccessKey=placeholder"
    }
  }

  assert {
    condition     = output.cloud_run_sidecar_container.ports.container_port == 8088 && output.cloud_run_sidecar_container.ports.name == "h2c" && output.cloud_run_sidecar_container.resources.cpu_idle == false
    error_message = "azure-eventhubs must use D-5 port 8088, h2c, and cpu_idle = false."
  }

  assert {
    condition     = output.bridge_env_vars["AMQP_TCP_ADDR"] == "127.0.0.1:5673" && output.bridge_env_vars["GOOGLE_CLOUD_ENABLE_DIRECT_PATH_XDS"] == "true"
    error_message = "azure-eventhubs must wire AMQP_TCP_ADDR=127.0.0.1:5673 and DirectPath xDS."
  }
}

run "compose_minimal_canonical_inputs_only" {
  command = plan

  variables {
    project_id = "min-proj-01"
    region     = "us-central1"
  }

  assert {
    condition     = output.cloud_run_sidecar_container != null && output.k8s_native_sidecar_spec != null && output.stage2_sdk_config != null && output.internal_service_uri == null
    error_message = "Calling _shared with only required project_id and region must succeed cleanly."
  }
}

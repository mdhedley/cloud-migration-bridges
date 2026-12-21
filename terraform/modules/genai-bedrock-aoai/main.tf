resource "google_model_armor_template" "guardrail" {
  count = var.create_model_armor_template ? 1 : 0

  project     = var.project_id
  location    = var.region
  template_id = local.effective_template_id
  labels      = var.labels

  filter_config {
    pi_and_jailbreak_filter_settings {
      filter_enforcement = "ENABLED"
      confidence_level   = var.pi_jailbreak_confidence_level
    }

    rai_settings {
      rai_filters {
        filter_type      = "SEXUALLY_EXPLICIT"
        confidence_level = var.rai_harm_threshold
      }
      rai_filters {
        filter_type      = "HATE_SPEECH"
        confidence_level = var.rai_harm_threshold
      }
      rai_filters {
        filter_type      = "HARASSMENT"
        confidence_level = var.rai_harm_threshold
      }
      rai_filters {
        filter_type      = "DANGEROUS"
        confidence_level = var.rai_harm_threshold
      }
    }

    malicious_uri_filter_settings {
      filter_enforcement = "ENABLED"
    }

    dynamic "sdp_settings" {
      for_each = var.enable_sdp_basic_filter ? [1] : []
      content {
        basic_config {
          filter_enforcement = "ENABLED"
        }
      }
    }
  }

  template_metadata {
    enforcement_type        = "INSPECT_AND_BLOCK"
    log_sanitize_operations = var.audit_profile != "minimal"
    log_template_operations = var.audit_profile != "minimal"
  }
}

# Least-privilege Vertex AI & Model Armor IAM bindings (never admin roles).
resource "google_project_iam_member" "vertex_ai_user" {
  for_each = local.iam_members

  project = var.project_id
  role    = "roles/aiplatform.user"
  member  = each.value
}

resource "google_project_iam_member" "model_armor_user" {
  for_each = local.iam_members

  project = var.project_id
  role    = "roles/modelarmor.user"
  member  = each.value
}

module "shared" {
  source = "../_shared"

  project_id                      = var.project_id
  region                          = var.region
  name_prefix                     = var.name_prefix
  deployment_topology             = var.deployment_topology
  auth_mode                       = var.auth_mode
  workforce_identity_pool_id      = var.workforce_identity_pool_id
  oidc_jwks_uri                   = var.oidc_jwks_uri
  oidc_issuer                     = var.oidc_issuer
  sts_session_kms_key_id          = var.sts_session_kms_key_id
  audit_profile                   = var.audit_profile
  immutable_audit_retention_days  = var.immutable_audit_retention_days
  backend_profile                 = var.backend_profile
  schema_mode                     = var.schema_mode
  auto_provision_dev              = var.auto_provision_dev
  workload_sa_email               = var.workload_sa_email
  bridge_image_tag                = var.bridge_image_tag
  vpc_network_id                  = var.vpc_network_id
  workload_identity_pool_id       = var.workload_identity_pool_id
  vpc_subnetwork_id               = var.vpc_subnetwork_id
  manage_project_iam_audit_config = var.manage_project_iam_audit_config
  labels                          = var.labels

  bridge_slug                 = "genai-bedrock-aoai"
  source_cloud                = "multi-cloud"
  bridge_image_registry       = var.bridge_image_registry
  listen_port                 = var.listen_port
  enable_immutable_audit_sink = var.enable_immutable_audit_sink
  allow_destructive_dev       = var.allow_destructive_dev
  audit_log_raw_keys          = var.audit_log_raw_keys
  audit_read_sample_rate      = var.audit_read_sample_rate
  oidc_audiences              = var.oidc_audiences
  direct_path_enabled         = var.direct_path_enabled
  audit_config_services       = local.audit_services

  app_env_var_keys = compact([
    "AWS_ENDPOINT_URL_BEDROCK_RUNTIME",
    var.enable_sts_broker ? "AWS_ENDPOINT_URL_STS" : "",
    "AZURE_OPENAI_ENDPOINT",
  ])

  extra_env_vars   = local.extra_env_vars
  gcp_resource_ids = local.bridge_resource_ids

  stage2_extra_config = {
    default_port              = "8092"
    enable_sts_broker         = tostring(var.enable_sts_broker)
    model_armor_template      = local.effective_model_armor_template != null ? local.effective_model_armor_template : ""
    model_armor_scan_output   = tostring(var.model_armor_scan_output)
    vertex_fallback_locations = join(",", var.vertex_fallback_locations)
  }
}

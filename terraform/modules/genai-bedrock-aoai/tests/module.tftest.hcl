mock_provider "google" {}

run "sidecar_spec_model_armor_and_endpoints" {
  command = plan

  variables {
    project_id                  = "demo-migration-proj"
    region                      = "us-central1"
    name_prefix                 = "genai"
    deployment_topology         = "sidecar_spec"
    auth_mode                   = "FEDERATED_PRINCIPAL"
    audit_profile               = "mutations_and_denials"
    workload_sa_email           = "app@demo-migration-proj.iam.gserviceaccount.com"
    create_model_armor_template = true
    model_armor_template_id     = "e2e-armor"
    enable_sdp_basic_filter     = true
    vertex_fallback_locations   = ["us-east5", "global"]
    model_routing_map = {
      "amazon.nova-lite-v1:0" = "gemini-4-hydrogen"
    }
  }

  assert {
    condition     = output.cloud_run_sidecar_container.ports.container_port == 8092 && output.k8s_native_sidecar_spec.ports[0].containerPort == 8092
    error_message = "Expected sidecar container ports to expose 8092."
  }

  assert {
    condition = (
      output.app_env_vars["AWS_ENDPOINT_URL_BEDROCK_RUNTIME"] == "http://127.0.0.1:8092" &&
      output.app_env_vars["AWS_ENDPOINT_URL_STS"] == "http://127.0.0.1:8092" &&
      output.app_env_vars["AZURE_OPENAI_ENDPOINT"] == "http://127.0.0.1:8092"
    )
    error_message = "Expected Bedrock Runtime, STS, and Azure OpenAI loopback endpoints on :8092."
  }

  assert {
    condition     = output.model_armor_template_name == "projects/demo-migration-proj/locations/us-central1/templates/e2e-armor"
    error_message = "Expected resolved Model Armor template resource name."
  }

  assert {
    condition     = output.bridge_env_vars["MODEL_ARMOR_TEMPLATE"] == "projects/demo-migration-proj/locations/us-central1/templates/e2e-armor" && output.bridge_env_vars["VERTEX_FALLBACK_LOCATIONS"] == "us-east5,global"
    error_message = "Expected MODEL_ARMOR_TEMPLATE and VERTEX_FALLBACK_LOCATIONS in bridge_env_vars."
  }

  assert {
    condition     = google_model_armor_template.guardrail[0].template_id == "e2e-armor" && google_model_armor_template.guardrail[0].template_metadata[0].enforcement_type == "INSPECT_AND_BLOCK"
    error_message = "Expected Model Armor template with INSPECT_AND_BLOCK."
  }

  assert {
    condition     = google_project_iam_member.vertex_ai_user["serviceAccount:app@demo-migration-proj.iam.gserviceaccount.com"].role == "roles/aiplatform.user" && google_project_iam_member.model_armor_user["serviceAccount:app@demo-migration-proj.iam.gserviceaccount.com"].role == "roles/modelarmor.user"
    error_message = "Expected least-privilege roles/aiplatform.user and roles/modelarmor.user bindings."
  }
}

run "cloud_run_internal_with_federated_principal" {
  command = plan

  variables {
    project_id          = "demo-migration-proj"
    region              = "us-central1"
    name_prefix         = "genai"
    deployment_topology = "cloud_run_internal"
    auth_mode           = "FEDERATED_PRINCIPAL"
    vpc_network_id      = "projects/demo-migration-proj/global/networks/vpc-main"
    workload_sa_email   = "app@demo-migration-proj.iam.gserviceaccount.com"
  }

  assert {
    condition     = output.internal_service_uri != null && output.cloud_run_sidecar_container == null && output.k8s_native_sidecar_spec == null
    error_message = "Expected internal_service_uri and null sidecar specs under cloud_run_internal."
  }
}

run "resources_only_retires_sidecar" {
  command = plan

  variables {
    project_id          = "demo-migration-proj"
    region              = "us-central1"
    deployment_topology = "resources_only"
    auth_mode           = "FEDERATED_PRINCIPAL"
  }

  assert {
    condition     = output.cloud_run_sidecar_container == null && output.k8s_native_sidecar_spec == null && output.stage2_sdk_config.bridge_slug == "genai-bedrock-aoai" && output.app_env_vars["GCP_PROJECT_ID"] == "demo-migration-proj"
    error_message = "Expected retired sidecar specs and populated stage2_sdk_config under resources_only."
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

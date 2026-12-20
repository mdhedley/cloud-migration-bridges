mock_provider "google" {}

run "sidecar_spec_identity_and_least_privilege" {
  command = plan

  variables {
    project_id                  = "demo-migration-proj"
    region                      = "us-central1"
    name_prefix                 = "ciam"
    deployment_topology         = "sidecar_spec"
    auth_mode                   = "FEDERATED_PRINCIPAL"
    workload_sa_email           = "app@demo-migration-proj.iam.gserviceaccount.com"
    blocking_before_sign_in_uri = "https://blocking-fn-demo.a.run.app/beforeSignIn"
    tenants = {
      corp-users = {
        display_name          = "Corporate Users"
        allow_password_signup = true
      }
    }
    oidc_idp_configs = {
      entra = {
        client_id = "entra-client-1"
        issuer    = "https://login.microsoftonline.com/common/v2.0"
      }
    }
    oidc_idp_client_secrets = {
      entra = "test-secret-placeholder"
    }
  }

  assert {
    condition     = google_identity_platform_oauth_idp_config.oidc["entra"].client_secret == "test-secret-placeholder"
    error_message = "Expected OIDC client_secret to resolve from sensitive oidc_idp_client_secrets map."
  }

  assert {
    condition     = output.cloud_run_sidecar_container.ports.container_port == 8094 && output.k8s_native_sidecar_spec.ports[0].containerPort == 8094
    error_message = "Expected sidecar container ports to expose 8094."
  }

  assert {
    condition = (
      output.app_env_vars["AWS_ENDPOINT_URL_COGNITO_IDENTITY_PROVIDER"] == "http://127.0.0.1:8094" &&
      output.app_env_vars["AWS_ENDPOINT_URL_STS"] == "http://127.0.0.1:8094" &&
      output.app_env_vars["ENTRA_AUTHORITY_ENDPOINT"] == "http://127.0.0.1:8094"
    )
    error_message = "Expected Cognito IDP, STS, and Entra loopback endpoints on :8094."
  }

  assert {
    condition     = google_project_iam_member.identity_viewer["serviceAccount:app@demo-migration-proj.iam.gserviceaccount.com"].role == "roles/identityplatform.viewer"
    error_message = "Expected least-privilege roles/identityplatform.viewer binding."
  }

  assert {
    condition     = length(google_project_iam_member.identity_admin) == 0 && length(google_project_iam_member.firestore_claims_overflow) == 0
    error_message = "Expected no admin or Firestore bindings by default in production multi-tenant profile."
  }

  assert {
    condition     = output.bridge_env_vars["AUDIT_PROFILE"] == "compliance_strict" && output.bridge_env_vars["CLAIMS_OVERFLOW_MAX_BYTES"] == "950"
    error_message = "Expected compliance_strict audit profile and 950B claims_overflow ceiling."
  }
}

run "claims_overflow_firestore_profile" {
  command = plan

  variables {
    project_id          = "demo-migration-proj"
    region              = "us-central1"
    name_prefix         = "b2b"
    deployment_topology = "sidecar_spec"
    auth_mode           = "FEDERATED_PRINCIPAL"
    backend_profile     = "identity-platform-firestore-claims-overflow"
    workload_sa_email   = "app@demo-migration-proj.iam.gserviceaccount.com"
  }

  assert {
    condition     = google_project_iam_member.firestore_claims_overflow["serviceAccount:app@demo-migration-proj.iam.gserviceaccount.com"].role == "roles/datastore.user"
    error_message = "Expected scoped roles/datastore.user binding when claims_overflow Firestore profile is active."
  }

  assert {
    condition     = output.bridge_env_vars["CLAIMS_OVERFLOW_STORE"] == "firestore" && output.bridge_env_vars["CLAIMS_OVERFLOW_COLLECTION"] == "_bridge_idp_claims"
    error_message = "Expected CLAIMS_OVERFLOW_STORE=firestore and _bridge_idp_claims collection."
  }
}

run "cloud_run_internal_with_federated_principal" {
  command = plan

  variables {
    project_id          = "demo-migration-proj"
    region              = "us-central1"
    name_prefix         = "idp"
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
    saml_idp_configs = {
      okta = {
        idp_entity_id    = "https://idp.example.com/saml"
        sso_url          = "https://idp.example.com/sso"
        sp_entity_id     = "https://sp.example.com/saml"
        callback_uri     = "https://demo-migration-proj.firebaseapp.com/__/auth/handler"
        idp_certificates = ["-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----"]
      }
    }
  }

  assert {
    condition     = output.cloud_run_sidecar_container == null && output.k8s_native_sidecar_spec == null && output.stage2_sdk_config.bridge_slug == "identity-cognito-entra" && output.app_env_vars["GCP_PROJECT_ID"] == "demo-migration-proj"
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

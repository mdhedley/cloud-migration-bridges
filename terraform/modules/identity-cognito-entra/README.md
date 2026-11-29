# `identity-cognito-entra` Composable Terraform Module

Provisions Google Cloud Identity Platform project configuration (`google_identity_platform_config`), optional multi-tenant `google_identity_platform_tenant` resources, optional inbound OIDC (`google_identity_platform_oauth_idp_config`) and SAML (`google_identity_platform_inbound_saml_config`) federation configs, least-privilege IAM bindings (`roles/identityplatform.viewer` by default, opt-in/dev-only `roles/identityplatform.admin`, conditional scoped `roles/datastore.user` for `>1,000B` `claims_overflow`), compliance-strict Data Access Audit Logs, and Stage 1 / Stage 2 wiring for the unified `identity-cognito-entra` Tier-2 bridge (HTTP `:8094`).

## Topologies

- `sidecar_spec` (default): Exposes `127.0.0.1:8094` via `cloud_run_sidecar_container` and `k8s_native_sidecar_spec`, populating `AWS_ENDPOINT_URL_COGNITO_IDP`, `AWS_ENDPOINT_URL_STS`, and `ENTRA_AUTHORITY_ENDPOINT` in `app_env_vars`.
- `cloud_run_internal`: Deploys a VPC-internal Cloud Run v2 service with Direct VPC Egress (`WORKLOAD_PASSTHROUGH` is rejected at `plan` time).
- `resources_only`: Stage 2/3 sidecar retirement emitting `stage2_sdk_config` and `GCP_PROJECT_ID`/`GCP_REGION` app environment variables while retaining Identity Platform resources and IAM bindings.

## Security & Least Privilege

- Defaults `audit_profile = "compliance_strict"` and `auth_mode = "FEDERATED_PRINCIPAL"`.
- Grants only `roles/identityplatform.viewer` by default; `roles/identityplatform.admin` is provisioned only when `enable_admin_mutations = true` or `auto_provision_dev = true` (never `roles/owner` or `roles/editor`).
- Grants `roles/datastore.user` with an IAM database condition when `enable_claims_overflow_store = true` or `backend_profile = "identity-platform-firestore-claims-overflow"`.
- Rejects `deployment_topology = "cloud_run_internal"` combined with `auth_mode = "WORKLOAD_PASSTHROUGH"`.

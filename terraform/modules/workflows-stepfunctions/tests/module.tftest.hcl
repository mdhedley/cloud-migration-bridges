mock_provider "google" {}

run "sidecar_spec_workflows_and_endpoints" {
  command = plan

  variables {
    project_id          = "demo-migration-proj"
    region              = "us-central1"
    name_prefix         = "orders"
    deployment_topology = "sidecar_spec"
    auth_mode           = "FEDERATED_PRINCIPAL"
    audit_profile       = "mutations_and_denials"
    workload_sa_email   = "app@demo-migration-proj.iam.gserviceaccount.com"
    workflows = {
      order-saga = {
        description     = "Transpiled order saga workflow"
        source_contents = "main:\n  params: [input]\n  steps:\n    - ok:\n        return: $${input}\n"
      }
    }
  }

  assert {
    condition     = output.cloud_run_sidecar_container.ports.container_port == 8093 && output.k8s_native_sidecar_spec.ports[0].containerPort == 8093
    error_message = "Expected sidecar container ports to expose 8093."
  }

  assert {
    condition = (
      output.app_env_vars["AWS_ENDPOINT_URL_SFN"] == "http://127.0.0.1:8093" &&
      output.app_env_vars["AWS_ENDPOINT_URL_STS"] == "http://127.0.0.1:8093" &&
      output.app_env_vars["AZURE_LOGICAPPS_TRIGGER_ENDPOINT"] == "http://127.0.0.1:8093"
    )
    error_message = "Expected Step Functions, STS, and Azure Logic Apps loopback endpoints on :8093."
  }

  assert {
    condition     = google_workflows_workflow.workflow["order-saga"].name == "orders-order-saga" && google_workflows_workflow.workflow["order-saga"].service_account == "app@demo-migration-proj.iam.gserviceaccount.com"
    error_message = "Expected provisioned google_workflows_workflow resource with prefixed name and workload SA."
  }

  assert {
    condition     = google_project_iam_member.workflows_invoker["serviceAccount:app@demo-migration-proj.iam.gserviceaccount.com"].role == "roles/workflows.invoker" && google_project_iam_member.workflows_viewer["serviceAccount:app@demo-migration-proj.iam.gserviceaccount.com"].role == "roles/workflows.viewer"
    error_message = "Expected least-privilege roles/workflows.invoker and roles/workflows.viewer bindings."
  }

  assert {
    condition     = length(google_cloud_tasks_queue.distributed_map) == 0 && output.distributed_map_queue_id == null
    error_message = "Expected no Cloud Tasks queue when using default cloud-workflows-native profile."
  }
}

run "cloud_workflows_plus_cloud_tasks_profile" {
  command = plan

  variables {
    project_id          = "demo-migration-proj"
    region              = "us-central1"
    name_prefix         = "fanout"
    deployment_topology = "sidecar_spec"
    auth_mode           = "FEDERATED_PRINCIPAL"
    backend_profile     = "cloud-workflows-plus-cloud-tasks"
    workload_sa_email   = "app@demo-migration-proj.iam.gserviceaccount.com"
  }

  assert {
    condition     = length(google_cloud_tasks_queue.distributed_map) == 1 && google_cloud_tasks_queue.distributed_map[0].name == "fanout-sfn-dist-map"
    error_message = "Expected Cloud Tasks queue provisioned under cloud-workflows-plus-cloud-tasks."
  }

  assert {
    condition     = google_project_iam_member.cloudtasks_enqueuer["serviceAccount:app@demo-migration-proj.iam.gserviceaccount.com"].role == "roles/cloudtasks.enqueuer"
    error_message = "Expected least-privilege roles/cloudtasks.enqueuer binding."
  }

  assert {
    condition     = output.bridge_env_vars["CLOUD_TASKS_QUEUE"] == "projects/demo-migration-proj/locations/us-central1/queues/fanout-sfn-dist-map"
    error_message = "Expected CLOUD_TASKS_QUEUE in bridge_env_vars."
  }
}

run "cloud_run_internal_with_federated_principal" {
  command = plan

  variables {
    project_id          = "demo-migration-proj"
    region              = "us-central1"
    name_prefix         = "sfn"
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
    condition     = output.cloud_run_sidecar_container == null && output.k8s_native_sidecar_spec == null && output.stage2_sdk_config.bridge_slug == "workflows-stepfunctions" && output.app_env_vars["GCP_PROJECT_ID"] == "demo-migration-proj"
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

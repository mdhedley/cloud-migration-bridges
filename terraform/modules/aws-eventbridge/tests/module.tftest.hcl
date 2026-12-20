mock_provider "google" {
  mock_resource "google_logging_project_sink" {
    defaults = {
      writer_identity = "serviceAccount:service-123456789012@gcp-sa-logging.iam.gserviceaccount.com"
    }
  }
}

variables {
  project_id = "demo-eventbridge-proj"
  region     = "us-central1"
}

run "empty_defaults_zero_resources_and_canonical_outputs" {
  command = apply

  assert {
    condition     = output.app_env_vars["AWS_ENDPOINT_URL_EVENTBRIDGE"] == "http://127.0.0.1:8085"
    error_message = "Expected default AWS_ENDPOINT_URL_EVENTBRIDGE on port 8085."
  }

  assert {
    condition     = output.app_env_vars["AWS_ENDPOINT_URL_STS"] == "http://127.0.0.1:8085"
    error_message = "Expected default AWS_ENDPOINT_URL_STS on port 8085."
  }

  assert {
    condition     = output.cloud_run_sidecar_container != null && output.k8s_native_sidecar_spec != null
    error_message = "Expected sidecar specs under default sidecar_spec topology."
  }

  assert {
    condition     = output.internal_service_uri == null
    error_message = "Expected null internal_service_uri for sidecar_spec."
  }

  assert {
    condition     = length(google_eventarc_message_bus.bus) == 0 && length(google_eventarc_pipeline.target) == 0 && length(google_eventarc_enrollment.rule_target) == 0
    error_message = "Expected zero Eventarc buses/pipelines/enrollments with empty defaults."
  }

  assert {
    condition     = length(output.message_bus_ids) == 0 && length(output.compiled_cel_expressions) == 0
    error_message = "Expected empty message_bus_ids and compiled_cel_expressions by default."
  }
}

run "eventarc_buses_cel_rules_pipelines_hybrid_and_iam" {
  command = plan

  variables {
    workload_sa_email  = "app@demo-eventbridge-proj.iam.gserviceaccount.com"
    enable_gcs_archive = true
    event_buses = {
      default = {
        backend_mode = "eventarc_advanced"
      }
      firehose = {
        backend_mode = "pubsub_hybrid"
      }
    }
    rules = {
      orders-rule = {
        event_bus_name     = "default"
        event_pattern_json = "{\"source\":[\"com.acme.orders\"],\"detail-type\":[\"Order Completed\"],\"detail\":{\"total\":[{\"numeric\":[\">=\",100,\"<\",5000]}],\"sku\":[{\"prefix\":\"PRO-\"}]}}"
        enabled            = true
        targets = [
          {
            id                            = "http-receiver"
            type                          = "cloud_run"
            uri                           = "https://orders-receiver-demo.run.app/events"
            enable_aws_envelope_transform = true
            max_retry_attempts            = 7
          }
        ]
      }
    }
  }

  assert {
    condition     = google_eventarc_message_bus.bus["default"].message_bus_id == "bridge-eb-default"
    error_message = "Expected Eventarc Message Bus for default."
  }

  assert {
    condition     = google_pubsub_topic.hybrid_bus["firehose"].name == "bridge-eb-firehose"
    error_message = "Expected Pub/Sub topic for pubsub_hybrid bus."
  }

  assert {
    condition     = google_pubsub_topic.archive[0].name == "bridge-eb-archive"
    error_message = "Expected archive Pub/Sub topic when enable_gcs_archive = true."
  }

  assert {
    condition     = strcontains(output.compiled_cel_expressions["orders-rule"], "message.source == \"com.acme.orders\"") && strcontains(output.compiled_cel_expressions["orders-rule"], "Payload.sku.startsWith(\"PRO-\")")
    error_message = "Expected EventPattern compiled into Eventarc CEL expression."
  }

  assert {
    condition     = length(google_eventarc_pipeline.target["orders-rule:http-receiver"].mediations) == 1
    error_message = "Expected AWS envelope mediation when enable_aws_envelope_transform = true."
  }

  assert {
    condition     = google_eventarc_enrollment.rule_target["orders-rule:http-receiver"].cel_match == output.compiled_cel_expressions["orders-rule"]
    error_message = "Expected Eventarc enrollment cel_match to use compiled CEL expression."
  }

  assert {
    condition     = google_project_iam_member.eventarc_publisher[0].role == "roles/eventarc.publisher" && google_project_iam_member.eventarc_viewer[0].role == "roles/eventarc.viewer"
    error_message = "Expected least-privilege project-level Eventarc IAM bindings."
  }

  assert {
    condition     = google_pubsub_topic_iam_member.hybrid_publisher["firehose"].role == "roles/pubsub.publisher"
    error_message = "Expected least-privilege roles/pubsub.publisher on pubsub_hybrid topic."
  }
}

run "eb_pattern_to_cel_edge_cases" {
  command = plan

  variables {
    event_buses = {
      default = {
        backend_mode = "eventarc_advanced"
      }
    }
    rules = {
      prefix-suffix-ignore-case = {
        event_bus_name     = "default"
        event_pattern_json = "{\"detail\":{\"sku\":[{\"prefix\":{\"equals-ignore-case\":\"pro-\"}}],\"tag\":[{\"suffix\":{\"equals-ignore-case\":\"-XL\"}}]}}"
      }
      or-combinator = {
        event_bus_name     = "default"
        event_pattern_json = "{\"$or\":[{\"detail\":{\"tier\":[\"VIP\"]}},{\"detail\":{\"total\":[{\"numeric\":[\">\",1000]}]}}]}"
      }
      nested-detail-3-levels = {
        event_bus_name     = "default"
        event_pattern_json = "{\"detail\":{\"order\":{\"customer\":{\"tier\":[\"GOLD\"]}}}}"
      }
      multi-matcher-array = {
        event_bus_name     = "default"
        event_pattern_json = "{\"detail\":{\"sku\":[{\"prefix\":\"PRO-\"},{\"suffix\":\"-XL\"}]}}"
      }
      anything-but-variants = {
        event_bus_name     = "default"
        event_pattern_json = "{\"detail\":{\"env\":[{\"anything-but\":\"dev\"}],\"code\":[{\"anything-but\":0}],\"region\":[{\"anything-but\":[\"a\",\"b\"]}],\"tmp\":[{\"anything-but\":{\"prefix\":\"tmp-\"}}],\"legacy\":[{\"anything-but\":{\"suffix\":\"-old\"}}],\"mode\":[{\"anything-but\":{\"equals-ignore-case\":\"TEST\"}}],\"glob\":[{\"anything-but\":{\"wildcard\":\"*.tmp\"}}]}}"
      }
      wildcard-regex-escape = {
        event_bus_name     = "default"
        event_pattern_json = "{\"detail\":{\"path\":[{\"wildcard\":\"/api/*/v1.0?a=1+2\"}]}}"
      }
      numeric-exists-cidr = {
        event_bus_name     = "default"
        event_pattern_json = "{\"detail\":{\"count\":[{\"numeric\":[\"=\",5]}],\"coupon\":[{\"exists\":true}],\"ip\":[{\"cidr\":\"10.0.0.0/8\"}]}}"
      }
      top-level-and-malformed = {
        event_bus_name     = "default"
        event_pattern_json = "{\"id\":[\"ev-1\"],\"resources\":[\"arn:aws:s3:::b\"],\"account\":[\"123456789012\"]}"
      }
      malformed-json = {
        event_bus_name     = "default"
        event_pattern_json = "{bad"
      }
    }
  }

  assert {
    condition     = strcontains(output.compiled_cel_expressions["prefix-suffix-ignore-case"], "Payload.sku.lowerAscii().startsWith(\"pro-\")") && strcontains(output.compiled_cel_expressions["prefix-suffix-ignore-case"], "Payload.tag.lowerAscii().endsWith(\"-xl\")")
    error_message = "Expected prefix/suffix equals-ignore-case to compile to lowerAscii().startsWith/endsWith."
  }

  assert {
    condition     = output.compiled_cel_expressions["or-combinator"] == "((Payload.tier == \"VIP\") || (double(Payload.total) > 1000))"
    error_message = "Expected $or combinator to compile into ||-joined CEL."
  }

  assert {
    condition     = output.compiled_cel_expressions["nested-detail-3-levels"] == "Payload.order.customer.tier == \"GOLD\""
    error_message = "Expected 3-level nested detail object to compile to Payload.order.customer.tier."
  }

  assert {
    condition     = output.compiled_cel_expressions["multi-matcher-array"] == "(Payload.sku.startsWith(\"PRO-\") || Payload.sku.endsWith(\"-XL\"))"
    error_message = "Expected multi-matcher array to compile to ||-joined CEL clauses."
  }

  assert {
    condition = (
      strcontains(output.compiled_cel_expressions["anything-but-variants"], "(\"env\" in Payload && Payload.env != \"dev\")") &&
      strcontains(output.compiled_cel_expressions["anything-but-variants"], "(\"code\" in Payload && double(Payload.code) != 0)") &&
      strcontains(output.compiled_cel_expressions["anything-but-variants"], "(\"region\" in Payload && !(Payload.region in [\"a\",\"b\"]))") &&
      strcontains(output.compiled_cel_expressions["anything-but-variants"], "(\"tmp\" in Payload && !Payload.tmp.startsWith(\"tmp-\"))") &&
      strcontains(output.compiled_cel_expressions["anything-but-variants"], "(\"legacy\" in Payload && !Payload.legacy.endsWith(\"-old\"))") &&
      strcontains(output.compiled_cel_expressions["anything-but-variants"], "(\"mode\" in Payload && Payload.mode.lowerAscii() != \"test\")") &&
      strcontains(output.compiled_cel_expressions["anything-but-variants"], "(\"glob\" in Payload && !Payload.glob.matches(\"^.*\\\\.tmp$\"))")
    )
    error_message = "Expected scalar, numeric, list, and operator anything-but variants to compile to valid CEL."
  }

  assert {
    condition     = output.compiled_cel_expressions["wildcard-regex-escape"] == "Payload.path.matches(\"^/api/.*/v1\\\\.0\\\\?a=1\\\\+2$\")"
    error_message = "Expected wildcard compiler to escape regex metacharacters before replacing * with .*."
  }

  assert {
    condition = (
      strcontains(output.compiled_cel_expressions["numeric-exists-cidr"], "double(Payload.count) == 5") &&
      strcontains(output.compiled_cel_expressions["numeric-exists-cidr"], "(\"coupon\" in Payload)") &&
      strcontains(output.compiled_cel_expressions["numeric-exists-cidr"], "cidrMatch(Payload.ip, \"10.0.0.0/8\")")
    )
    error_message = "Expected numeric =, exists, and cidr to compile cleanly."
  }

  assert {
    condition = (
      strcontains(output.compiled_cel_expressions["top-level-and-malformed"], "message.id == \"ev-1\"") &&
      strcontains(output.compiled_cel_expressions["top-level-and-malformed"], "message.ebresources == \"arn:aws:s3:::b\"") &&
      strcontains(output.compiled_cel_expressions["top-level-and-malformed"], "message.attributes[\"account\"] == \"123456789012\"")
    )
    error_message = "Expected top-level id, resources, and custom attributes to map to message.* CEL fields."
  }

  assert {
    condition     = output.compiled_cel_expressions["malformed-json"] == "true"
    error_message = "Expected malformed JSON event_pattern_json to fall back safely to \"true\"."
  }
}

run "cloud_run_internal_topology" {
  command = plan

  variables {
    deployment_topology = "cloud_run_internal"
    auth_mode           = "FEDERATED_PRINCIPAL"
    vpc_network_id      = "projects/demo-eventbridge-proj/global/networks/default"
    workload_sa_email   = "app@demo-eventbridge-proj.iam.gserviceaccount.com"
  }

  assert {
    condition     = output.internal_service_uri != null
    error_message = "Expected non-null internal_service_uri for cloud_run_internal."
  }

  assert {
    condition     = output.cloud_run_sidecar_container == null
    error_message = "Expected null sidecar spec for cloud_run_internal."
  }
}

run "reject_passthrough_with_cloud_run_internal" {
  command = plan

  variables {
    workload_sa_email   = "app@demo-eventbridge-proj.iam.gserviceaccount.com"
    deployment_topology = "cloud_run_internal"
    auth_mode           = "WORKLOAD_PASSTHROUGH"
    vpc_network_id      = "projects/demo-eventbridge-proj/global/networks/default"
  }

  expect_failures = [
    var.auth_mode,
  ]
}

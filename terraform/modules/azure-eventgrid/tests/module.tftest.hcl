mock_provider "google" {
  mock_resource "google_logging_project_sink" {
    defaults = {
      writer_identity = "serviceAccount:service-123456789012@gcp-sa-logging.iam.gserviceaccount.com"
    }
  }
}

variables {
  project_id = "demo-eventgrid-proj"
  region     = "us-central1"
}

run "empty_defaults_zero_resources_and_canonical_outputs" {
  command = apply

  assert {
    condition     = output.app_env_vars["AZURE_EVENTGRID_ENDPOINT"] == "http://127.0.0.1:8086"
    error_message = "Expected default AZURE_EVENTGRID_ENDPOINT on port 8086."
  }

  assert {
    condition     = output.app_env_vars["EVENTGRID_TOPIC_ENDPOINT"] == "http://127.0.0.1:8086"
    error_message = "Expected default EVENTGRID_TOPIC_ENDPOINT on port 8086."
  }

  assert {
    condition     = output.app_env_vars["AZURE_EVENTGRID_NAMESPACE_ENDPOINT"] == "http://127.0.0.1:8086"
    error_message = "Expected default AZURE_EVENTGRID_NAMESPACE_ENDPOINT on port 8086."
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
    condition     = length(google_eventarc_message_bus.bus) == 0 && length(google_pubsub_topic.ns_topic) == 0 && length(google_pubsub_subscription.ns_sub) == 0
    error_message = "Expected zero Eventarc/PubSub resources with empty defaults."
  }
}

run "eventarc_buses_domains_cel_and_namespaces_pull" {
  command = plan

  variables {
    workload_sa_email = "app@demo-eventgrid-proj.iam.gserviceaccount.com"
    custom_topics = {
      orders-topic = {
        backend = "eventarc"
        push_subscriptions = {
          orders-hook = {
            endpoint_type      = "cloud_run"
            uri                = "https://orders-receiver.run.app/events"
            cel_filter         = "message.type == \"Acme.Orders.OrderCreated\""
            max_retry_attempts = 6
          }
        }
      }
      legacy-ps = {
        backend = "pubsub"
      }
    }
    event_domains = {
      orders-domain = {
        domain_topics = {
          tenant-alpha = {
            endpoint_type = "http"
            uri           = "https://alpha.example.com/webhook"
          }
        }
      }
    }
    namespaces = {
      orders-ns = {
        topics = {
          orders-events = {
            pull_subscriptions = {
              orders-pull-sub = {
                lock_duration_seconds = 60
                max_delivery_count    = 10
                enable_dlq            = true
              }
            }
          }
        }
      }
    }
  }

  assert {
    condition     = google_eventarc_message_bus.bus["topic:orders-topic"].message_bus_id == "bridge-eg-orders-topic"
    error_message = "Expected Eventarc Message Bus for orders-topic."
  }

  assert {
    condition     = google_eventarc_message_bus.bus["domain:orders-domain"].message_bus_id == "bridge-eg-dom-orders-domain"
    error_message = "Expected Eventarc Message Bus for orders-domain."
  }

  assert {
    condition     = google_eventarc_enrollment.push["domain:orders-domain:tenant-alpha"].cel_match == "message.egdomaintopic == \"tenant-alpha\""
    error_message = "Expected Event Domain enrollment cel_match filtering by egdomaintopic."
  }

  assert {
    condition     = google_pubsub_topic.custom["legacy-ps"].name == "bridge-eg-legacy-ps"
    error_message = "Expected Pub/Sub topic for pubsub custom topic."
  }

  assert {
    condition     = google_pubsub_topic.ns_topic["orders-ns:orders-events"].name == "bridge-egns-orders-ns-orders-events"
    error_message = "Expected Namespace Pub/Sub topic."
  }

  assert {
    condition     = google_pubsub_subscription.ns_sub["orders-ns:orders-events:orders-pull-sub"].ack_deadline_seconds == 60
    error_message = "Expected Namespace Pub/Sub pull subscription with ack_deadline_seconds=60."
  }

  assert {
    condition     = google_pubsub_topic.ns_dlq["orders-ns:orders-events:orders-pull-sub"].name == "bridge-egdlq-orders-ns-orders-events-orders-pull-sub"
    error_message = "Expected Namespace DLQ Pub/Sub topic."
  }

  assert {
    condition     = google_project_iam_member.eventarc_publisher[0].role == "roles/eventarc.publisher" && google_project_iam_member.eventarc_viewer[0].role == "roles/eventarc.viewer"
    error_message = "Expected project-level Eventarc publisher/viewer IAM bindings."
  }

  assert {
    condition     = google_pubsub_topic_iam_member.ns_publisher["orders-ns:orders-events"].role == "roles/pubsub.publisher"
    error_message = "Expected roles/pubsub.publisher on Namespace topic."
  }

  assert {
    condition     = google_pubsub_subscription_iam_member.ns_subscriber["orders-ns:orders-events:orders-pull-sub"].role == "roles/pubsub.subscriber" && google_pubsub_subscription_iam_member.ns_viewer["orders-ns:orders-events:orders-pull-sub"].role == "roles/pubsub.viewer"
    error_message = "Expected roles/pubsub.subscriber and roles/pubsub.viewer on Namespace subscription."
  }
}

run "cloud_run_internal_topology" {
  command = plan

  variables {
    deployment_topology = "cloud_run_internal"
    auth_mode           = "FEDERATED_PRINCIPAL"
    vpc_network_id      = "projects/demo-eventgrid-proj/global/networks/default"
    workload_sa_email   = "app@demo-eventgrid-proj.iam.gserviceaccount.com"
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
    workload_sa_email   = "app@demo-eventgrid-proj.iam.gserviceaccount.com"
    deployment_topology = "cloud_run_internal"
    auth_mode           = "WORKLOAD_PASSTHROUGH"
    vpc_network_id      = "projects/demo-eventgrid-proj/global/networks/default"
  }

  expect_failures = [
    var.auth_mode,
  ]
}

run "reject_invalid_custom_topic_endpoint_type" {
  command = plan

  variables {
    custom_topics = {
      orders-topic = {
        push_subscriptions = {
          sub1 = {
            endpoint_type = "invalid_endpoint"
            uri           = "https://example.com/hook"
          }
        }
      }
    }
  }

  expect_failures = [
    var.custom_topics,
  ]
}

run "reject_negative_custom_topic_max_retry_attempts" {
  command = plan

  variables {
    custom_topics = {
      orders-topic = {
        push_subscriptions = {
          sub1 = {
            endpoint_type      = "http"
            uri                = "https://example.com/hook"
            max_retry_attempts = -1
          }
        }
      }
    }
  }

  expect_failures = [
    var.custom_topics,
  ]
}

run "reject_invalid_event_domain_endpoint_and_retries" {
  command = plan

  variables {
    event_domains = {
      orders-domain = {
        domain_topics = {
          t1 = {
            endpoint_type      = "invalid_endpoint"
            uri                = "https://example.com/hook"
            max_retry_attempts = -2
          }
        }
      }
    }
  }

  expect_failures = [
    var.event_domains,
  ]
}

run "reject_out_of_range_namespace_lock_duration" {
  command = plan

  variables {
    namespaces = {
      orders-ns = {
        topics = {
          t1 = {
            pull_subscriptions = {
              s1 = {
                lock_duration_seconds = 9
              }
            }
          }
        }
      }
    }
  }

  expect_failures = [
    var.namespaces,
  ]
}

run "reject_out_of_range_namespace_max_delivery_count" {
  command = plan

  variables {
    namespaces = {
      orders-ns = {
        topics = {
          t1 = {
            pull_subscriptions = {
              s1 = {
                max_delivery_count = 101
              }
            }
          }
        }
      }
    }
  }

  expect_failures = [
    var.namespaces,
  ]
}
